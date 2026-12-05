use std::future::poll_fn;
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Poll, Waker};
use std::time::Instant;

use async_unix::socket2::{Domain, Socket, Type};
use async_unix::{Config, Handle, Reader, Runtime, Stop, Writer, connect, listen, stream};
use time_ns::Span;

const T: Span = Span::seconds(5);

fn runtime(config: &Config) -> Runtime {
    Runtime::new(config).expect("runtime")
}

fn any_port() -> SocketAddr {
    "127.0.0.1:0".parse().expect("addr")
}

fn pair(h: &Handle) -> ((Reader, Writer), (Reader, Writer)) {
    let (left, right) = Socket::pair(Domain::UNIX, Type::STREAM, None).expect("socketpair");
    (
        stream(h, left).expect("left"),
        stream(h, right).expect("right"),
    )
}

#[test]
fn echo_over_tcp() {
    let mut rt = runtime(&Config::default());
    let h = rt.handle();
    let got = rt
        .block_on(async move {
            let mut l = listen(&h, any_port(), 64).expect("listen");
            let addr = l.local_addr().expect("addr");
            drop(h.spawn(async move {
                let (mut r, w, _) = l.accept().await.expect("accept");
                while let Some(line) = r.read_until(b'\n').await.expect("read") {
                    let mut out = line.to_vec();
                    out.push(b'\n');
                    w.write(&out).expect("write");
                }
                w.close().await.expect("close");
            }));
            let (mut r, w) = connect(&h, addr, T).await.expect("connect");
            for i in 0..1000 {
                w.write(format!("line {i}\n").as_bytes()).expect("write");
            }
            w.close().await.expect("close");
            let mut count = 0;
            while let Some(line) = r.read_until(b'\n').await.expect("read") {
                assert_eq!(line, format!("line {count}").as_bytes());
                count += 1;
            }
            count
        })
        .expect("runs");
    assert_eq!(got, 1000);
}

fn chain(h: &Handle, w: Writer, left: u32) {
    let next = h.clone();
    drop(h.spawn(async move {
        w.write(b"0123456789").expect("write");
        if left > 1 {
            chain(&next, w, left - 1);
        }
    }));
}

#[test]
fn writes_in_one_cycle_are_one_syscall() {
    let mut rt = runtime(&Config::default());
    let h = rt.handle();
    let (writes, bytes) = rt
        .block_on(async move {
            let ((_, w), (mut r, _keep)) = pair(&h);
            chain(&h, w.clone(), 100);
            h.kernel().yield_now().await;
            w.flushed().await.expect("flushed");
            while r.data().len() < 1000 {
                r.fill().await.expect("fill");
            }
            (w.stats().writes, r.data().len())
        })
        .expect("runs");
    assert_eq!((writes, bytes), (1, 1000));
}

#[test]
fn pushback_until_the_peer_reads() {
    let config = Config {
        write_budget: 4096,
        ..Config::default()
    };
    let mut rt = runtime(&config);
    let h = rt.handle();
    rt.block_on(async move {
        let ((_, w), (mut r, _keep)) = pair(&h);
        let chunk = vec![7u8; 1 << 20];
        let mut blocked = false;
        for _ in 0..256 {
            if h.time_source()
                .with_timeout(Span::milliseconds(20), w.send(&chunk))
                .await
                .is_err()
            {
                blocked = true;
                break;
            }
        }
        assert!(blocked, "send never waited on a peer that does not read");
        assert!(w.buffered() > 4096);
        let sent = w.stats().received;
        let drain = h.spawn(async move {
            let mut total = 0u64;
            while total < sent {
                let n = r.data().len();
                r.consume(n);
                total += n as u64;
                if total < sent {
                    r.fill().await.expect("fill");
                }
            }
            total
        });
        w.flushed().await.expect("flushed");
        assert_eq!(drain.await, sent);
    })
    .expect("runs");
}

#[test]
fn consumer_left_stops_the_writer() {
    let mut rt = runtime(&Config::default());
    let h = rt.handle();
    let stop = rt
        .block_on(async move {
            let ((_, w), peer) = pair(&h);
            drop(peer);
            let chunk = vec![1u8; 64 << 10];
            loop {
                match w.send(&chunk).await {
                    Ok(()) => {}
                    Err(stop) => {
                        assert_eq!(w.write(b"x"), Err(stop));
                        assert_eq!(w.stopped().await, stop);
                        return stop;
                    }
                }
            }
        })
        .expect("runs");
    assert_eq!(stop, Stop::ConsumerLeft);
}

#[test]
fn eof_clean_and_mid_line() {
    let mut rt = runtime(&Config::default());
    let h = rt.handle();
    rt.block_on(async move {
        let ((mut r, _w), (_r2, w2)) = pair(&h);
        w2.write(b"done\n").expect("write");
        w2.close().await.expect("close");
        assert_eq!(r.read_until(b'\n').await.expect("line"), Some(&b"done"[..]));
        assert_eq!(r.read_until(b'\n').await.expect("eof"), None);
        assert!(r.is_eof());

        let ((mut r, _w), (_r2, w2)) = pair(&h);
        w2.write(b"partial").expect("write");
        w2.close().await.expect("close");
        let e = r.read_until(b'\n').await.expect_err("mid-line eof");
        assert_eq!(e.kind(), io::ErrorKind::UnexpectedEof);
    })
    .expect("runs");
}

#[test]
fn read_until_one_byte_at_a_time() {
    let mut rt = runtime(&Config::default());
    let h = rt.handle();
    let lines = rt
        .block_on(async move {
            let ((mut r, _w), (_r2, w2)) = pair(&h);
            drop(h.spawn(async move {
                for b in b"alpha\nbeta\n\ngamma\n" {
                    w2.write(&[*b]).expect("write");
                    w2.flushed().await.expect("flushed");
                }
                w2.close().await.expect("close");
            }));
            let mut lines = Vec::new();
            while let Some(line) = r.read_until(b'\n').await.expect("read") {
                lines.push(String::from_utf8(line.to_vec()).expect("utf8"));
            }
            lines
        })
        .expect("runs");
    assert_eq!(lines, ["alpha", "beta", "", "gamma"]);
}

#[test]
fn connect_refused() {
    let mut rt = runtime(&Config::default());
    let h = rt.handle();
    let kind = rt
        .block_on(async move {
            let addr = listen(&h, any_port(), 1)
                .expect("listen")
                .local_addr()
                .expect("addr");
            connect(&h, addr, T)
                .await
                .expect_err("nobody listens")
                .kind()
        })
        .expect("runs");
    assert_eq!(kind, io::ErrorKind::ConnectionRefused);
}

#[test]
fn interest_is_not_resynced_per_message() {
    let mut rt = runtime(&Config::default());
    let h = rt.handle();
    rt.block_on(async move {
        let ((mut ra, wa), (mut rb, wb)) = pair(&h);
        drop(h.spawn(async move {
            while let Some(m) = rb.read_until(b'\n').await.expect("read") {
                let mut out = m.to_vec();
                out.push(b'\n');
                wb.write(&out).expect("write");
            }
        }));
        for i in 0..2000u32 {
            wa.write(format!("{i}\n").as_bytes()).expect("write");
            let m = ra.read_until(b'\n').await.expect("read").expect("line");
            assert_eq!(m, i.to_string().as_bytes());
        }
    })
    .expect("runs");
    let s = rt.stats();
    eprintln!("{s:?}");
    assert!(s.ctl < 200, "epoll_ctl per message: {s:?}");
}

#[test]
fn wake_from_another_thread() {
    let config = Config {
        max_wait: Span::seconds(10),
        ..Config::default()
    };
    let mut rt = runtime(&config);
    let start = Instant::now();
    rt.block_on(async move {
        for _ in 0..3 {
            let slot: Arc<Mutex<Option<Waker>>> = Arc::default();
            let done = Arc::new(AtomicBool::new(false));
            let (s, d) = (slot.clone(), done.clone());
            let t = std::thread::spawn(move || {
                std::thread::sleep(std::time::Duration::from_millis(20));
                d.store(true, Ordering::Release);
                if let Some(w) = s.lock().expect("lock").take() {
                    w.wake();
                }
            });
            poll_fn(|cx| {
                *slot.lock().expect("lock") = Some(cx.waker().clone());
                if done.load(Ordering::Acquire) {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            })
            .await;
            t.join().expect("thread");
        }
    })
    .expect("runs");
    assert!(start.elapsed() < std::time::Duration::from_secs(2));
}

#[test]
fn sleep_fires_at_or_after_its_deadline() {
    let mut rt = runtime(&Config::default());
    let h = rt.handle();
    rt.block_on(async move {
        let ts = h.time_source();
        for ms in [1, 3, 7] {
            let sleep = ts.after(Span::milliseconds(ms));
            let at = sleep.deadline();
            sleep.await;
            assert!(time_ns::Clock::now(&time_ns::WallClock) >= at);
            assert!(ts.now() >= at);
        }
    })
    .expect("runs");
}

#[test]
fn descriptors_reused_across_connections() {
    let mut rt = runtime(&Config::default());
    let h = rt.handle();
    rt.block_on(async move {
        let mut l = listen(&h, any_port(), 64).expect("listen");
        let addr = l.local_addr().expect("addr");
        drop(h.spawn(async move {
            loop {
                let (mut r, w, _) = l.accept().await.expect("accept");
                if let Some(m) = r.read_until(b'\n').await.expect("read") {
                    let mut out = m.to_vec();
                    out.push(b'\n');
                    w.write(&out).expect("write");
                }
            }
        }));
        for i in 0..200u32 {
            let (mut r, w) = connect(&h, addr, T).await.expect("connect");
            w.write(format!("{i}\n").as_bytes()).expect("write");
            assert_eq!(
                r.read_until(b'\n').await.expect("read"),
                Some(i.to_string().as_bytes())
            );
        }
    })
    .expect("runs");
}

#[test]
fn idle_with_a_closed_peer_does_not_spin() {
    let mut rt = runtime(&Config::default());
    let h = rt.handle();
    rt.block_on(async move {
        let ((mut r, _w), peer) = pair(&h);
        drop(peer);
        assert_eq!(r.fill().await.expect("eof"), 0);
        h.time_source().after(Span::milliseconds(100)).await;
    })
    .expect("runs");
    let s = rt.stats();
    assert!(s.turns < 20, "spinning: {s:?}");
}
