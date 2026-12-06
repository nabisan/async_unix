use std::hint::black_box;
use std::net::SocketAddr;
use std::time::Instant;

use async_unix::socket2::{Domain, Socket, Type};
use async_unix::{Config, Runtime, connect, listen, stream};
use time_ns::{Clock, Span, WallClock};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const ROUND_TRIPS: u64 = 100_000;
const LINES: u64 = 1_000_000;
const SLEEPS: usize = 2_000;

fn report(name: &str, calls: u64, start: Instant) {
    let tenths = start.elapsed().as_nanos() * 10 / u128::from(calls);
    println!("{name:<36} {:>7}.{} ns/op", tenths / 10, tenths % 10);
}

fn addr() -> SocketAddr {
    "127.0.0.1:0".parse().expect("addr")
}

fn ping_pong() {
    let mut rt = Runtime::new(&Config::default()).expect("runtime");
    let h = rt.handle();
    let start = Instant::now();
    rt.block_on(async move {
        let mut l = listen(&h, addr(), 64).expect("listen");
        let at = l.local_addr().expect("addr");
        drop(h.spawn(async move {
            let (mut r, w, _) = l.accept().await.expect("accept");
            while r.fill().await.expect("fill") > 0 {
                while r.data().len() >= 8 {
                    w.write(&r.data()[..8]).expect("write");
                    r.consume(8);
                }
            }
        }));
        let (mut r, w) = connect(&h, at, Span::seconds(5)).await.expect("connect");
        for i in 0..ROUND_TRIPS {
            w.write(&i.to_le_bytes()).expect("write");
            while r.data().len() < 8 {
                r.fill().await.expect("fill");
            }
            r.consume(8);
        }
    })
    .expect("runs");
    report("tcp ping-pong round trip, 8 B", ROUND_TRIPS, start);

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .build()
        .expect("tokio");
    let start = Instant::now();
    rt.block_on(async {
        let l = tokio::net::TcpListener::bind(addr()).await.expect("bind");
        let at = l.local_addr().expect("addr");
        tokio::spawn(async move {
            let (mut s, _) = l.accept().await.expect("accept");
            s.set_nodelay(true).expect("nodelay");
            let mut b = [0u8; 8];
            while s.read_exact(&mut b).await.is_ok() {
                s.write_all(&b).await.expect("write");
            }
        });
        let mut s = tokio::net::TcpStream::connect(at).await.expect("connect");
        s.set_nodelay(true).expect("nodelay");
        let mut b = [0u8; 8];
        for i in 0..ROUND_TRIPS {
            s.write_all(&i.to_le_bytes()).await.expect("write");
            s.read_exact(&mut b).await.expect("read");
        }
    });
    report("tokio: tcp ping-pong round trip", ROUND_TRIPS, start);
}

fn lines() {
    let mut rt = Runtime::new(&Config::default()).expect("runtime");
    let h = rt.handle();
    let start = Instant::now();
    let n = rt
        .block_on(async move {
            let (left, right) = Socket::pair(Domain::UNIX, Type::STREAM, None).expect("pair");
            let ((mut r, _w), (_r2, w2)) = (
                stream(&h, left).expect("left"),
                stream(&h, right).expect("right"),
            );
            drop(h.spawn(async move {
                for _ in 0..LINES {
                    w2.send(b"8=FIX.4.4|35=D|55=AAPL|44=187.25\n")
                        .await
                        .expect("send");
                }
                w2.close().await.expect("close");
            }));
            let mut n = 0u64;
            while let Some(line) = r.read_until(b'\n').await.expect("read") {
                black_box(line);
                n += 1;
            }
            n
        })
        .expect("runs");
    assert_eq!(n, LINES);
    report("socketpair lines, send + read_until", LINES, start);
}

fn sleep_lateness() {
    let mut rt = Runtime::new(&Config::default()).expect("runtime");
    let h = rt.handle();
    let mut late = rt
        .block_on(async move {
            let ts = h.time_source();
            let mut late = Vec::with_capacity(SLEEPS);
            for _ in 0..SLEEPS {
                let s = ts.after(Span::microseconds(500));
                let at = s.deadline();
                s.await;
                late.push((WallClock.now() - at).ns());
            }
            late
        })
        .expect("runs");
    lateness("sleep 500 us, lateness", &mut late);

    let mut late: Vec<i64> = (0..SLEEPS)
        .map(|_| {
            let at = WallClock.now() + Span::microseconds(500);
            std::thread::sleep(std::time::Duration::from_micros(500));
            (WallClock.now() - at).ns()
        })
        .collect();
    lateness("std::thread::sleep 500 us, lateness", &mut late);
}

fn lateness(name: &str, late: &mut [i64]) {
    late.sort_unstable();
    let p = |q: usize| late[(late.len() - 1) * q / 100] / 1000;
    let over = late.iter().filter(|&&ns| ns > 1_000_000).count();
    println!(
        "{name:<36} p50 {} us  p90 {} us  p99 {} us  max {} us  >1ms {over}",
        p(50),
        p(90),
        p(99),
        late[late.len() - 1] / 1000
    );
}

fn main() {
    ping_pong();
    lines();
    sleep_lateness();
}
