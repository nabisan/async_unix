use std::cell::{Cell, RefCell};
use std::future::Future;
use std::io;
use std::net::{Ipv4Addr, SocketAddr};
use std::rc::Rc;

use async_kernel::Ivar;
use async_unix::{Batch, Bind, CAPACITY, Config, Flow, Handle, Join, Loop, Runtime, Udp};
use expect_test::expect;
use time_ns::Span;

const GROUP: Ipv4Addr = Ipv4Addr::new(239, 255, 42, 99);
#[cfg(target_os = "macos")]
const LO: &str = "lo0";
#[cfg(target_os = "linux")]
const LO: &str = "lo";

fn on_lo(source: Option<Ipv4Addr>) -> Bind {
    Bind {
        join: Join {
            ifname: Some(LO.to_owned()),
            source,
        },
        ..Bind::default()
    }
}

fn sender(h: &Handle) -> Udp {
    let s = Udp::bind_any(h).expect("sender");
    s.set_mcast_ifname(LO).expect("mcast if");
    s.set_mcast_ttl(0).expect("ttl");
    s.set_mcast_loop(true).expect("loop");
    s
}

fn run<F: Future<Output = ()> + 'static>(f: impl FnOnce(Handle) -> F) {
    let mut rt = Runtime::new(&Config::default()).expect("runtime");
    let h = rt.handle();
    let limit = h.time_source().with_timeout(Span::seconds(5), f(h.clone()));
    rt.block_on(limit)
        .expect("runs")
        .expect("finishes within 5 s");
}

fn local(u: &Udp) -> SocketAddr {
    (Ipv4Addr::LOCALHOST, u.local_addr().expect("addr").port()).into()
}

fn text(b: &[u8]) -> String {
    String::from_utf8_lossy(b).into_owned()
}

fn msg(e: &io::Error) -> String {
    let s = e.to_string();
    s.split(" (os error").next().unwrap_or_default().to_owned()
}

async fn first(u: &Udp) -> String {
    let mut got = String::new();
    u.recv_loop(&Loop::default(), |p| {
        got = text(p.data());
        Flow::Stop
    })
    .await
    .expect("recv");
    got
}

async fn drain(h: &Handle, u: &Udp, wait: Span) -> Vec<String> {
    let stop = Ivar::new();
    let fill = stop.clone();
    let ts = h.time_source();
    drop(h.spawn(async move {
        ts.after(wait).await;
        let _ = fill.fill(());
    }));
    let lp = Loop {
        stop: Some(stop),
        ..Loop::default()
    };
    let mut got = Vec::new();
    u.recv_loop(&lp, |p| {
        got.push(text(p.data()));
        Flow::Continue
    })
    .await
    .expect("recv");
    got
}

async fn settle(h: &Handle) {
    let (x, y) = (Udp::bind_any(h).expect("x"), Udp::bind_any(h).expect("y"));
    x.send_to(b"settle", local(&y)).await.expect("send");
    first(&y).await;
}

fn bind() {
    run(|h| async move {
        for addr in ["0.0.0.0:0", "127.0.0.1:0"] {
            let u = Udp::bind(&h, addr.parse().expect("addr"), &Bind::default()).expect("bind");
            println!("{addr} port>0 {}", u.local_addr().expect("addr").port() > 0);
        }
        let a = Udp::bind_any(&h)
            .expect("bind_any")
            .local_addr()
            .expect("addr");
        println!("bind_any {} port>0 {}", a.ip(), a.port() > 0);
        let b = Bind {
            recv_buffer: Some(256 << 10),
            ..Bind::default()
        };
        let u = Udp::bind(&h, "127.0.0.1:0".parse().expect("addr"), &b).expect("bind");
        println!(
            "recv_buffer >= 256 KiB {}",
            u.recv_buffer_size().expect("size") >= 256 << 10
        );
        let v6 = Udp::bind(&h, "[ff02::1]:0".parse().expect("addr"), &Bind::default());
        println!("{}", v6.expect_err("v6 multicast"));
    });
    expect!(
        r"
        0.0.0.0:0 port>0 true
        127.0.0.1:0 port>0 true
        bind_any 0.0.0.0 port>0 true
        recv_buffer >= 256 KiB true
        IPv6 multicast ff02::1
        "
    );
}

fn stop_smoke() {
    run(|h| async move {
        let (a, b) = (Udp::bind_any(&h).expect("a"), Udp::bind_any(&h).expect("b"));
        for s in ["a", "b", "c", "d"] {
            a.send_to(s.as_bytes(), local(&b)).await.expect("send");
        }
        let r = b
            .recv_loop(&Loop::default(), |p| {
                let s = text(p.data());
                println!("got {s}");
                if s == "b" { Flow::Stop } else { Flow::Continue }
            })
            .await;
        println!("loop {r:?}");
        println!("next loop starts at {}", first(&b).await);
    });
    expect!(
        r"
        got a
        got b
        loop Ok(())
        next loop starts at c
        "
    );
}

fn recv_loop() {
    run(|h| async move {
        let (a, b) = (Udp::bind_any(&h).expect("a"), Udp::bind_any(&h).expect("b"));
        let words = ["a", "bcd", "efghijklmnop"];
        for w in words {
            a.send_to(w.as_bytes(), local(&b)).await.expect("send_to");
        }
        for w in words {
            a.send_to_now(w.as_bytes(), local(&b)).expect("send_to_now");
        }
        let mut n = 0;
        b.recv_loop(&Loop::default(), |p| {
            n += 1;
            println!(
                "{} from sender {} truncated {}",
                text(p.data()),
                p.from() == local(&a),
                p.truncated()
            );
            if n == 6 { Flow::Stop } else { Flow::Continue }
        })
        .await
        .expect("recv");
        let s = b.stats();
        println!("packets {} truncated {}", s.packets, s.truncated);
    });
    expect!(
        r"
        a from sender true truncated false
        bcd from sender true truncated false
        efghijklmnop from sender true truncated false
        a from sender true truncated false
        bcd from sender true truncated false
        efghijklmnop from sender true truncated false
        packets 6 truncated 0
        "
    );
}

fn batch_loop() {
    run(|h| async move {
        let (a, b) = (Udp::bind_any(&h).expect("a"), Udp::bind_any(&h).expect("b"));
        for w in [
            "Welcome", "to", "the", "jungle!", "You're", "gonna", "burn!",
        ] {
            a.send_to(w.as_bytes(), local(&b)).await.expect("send");
        }
        settle(&h).await;
        let mut batch = Batch::new(32, CAPACITY);
        b.batch_loop(&Loop::default(), &mut batch, |bt| {
            println!("batch of {}", bt.len());
            for (i, p) in bt.iter().enumerate() {
                println!(
                    "{i} {} from sender {}",
                    text(p.data()),
                    p.from() == local(&a)
                );
            }
            Flow::Stop
        })
        .await
        .expect("batch");
        println!("packets {}", b.stats().packets);
    });
    expect!(
        r"
        batch of 7
        0 Welcome from sender true
        1 to from sender true
        2 the from sender true
        3 jungle! from sender true
        4 You're from sender true
        5 gonna from sender true
        6 burn! from sender true
        packets 7
        "
    );
}

fn truncation() {
    run(|h| async move {
        let (a, b) = (Udp::bind_any(&h).expect("a"), Udp::bind_any(&h).expect("b"));
        let send = async |b: &Udp| {
            for p in [vec![b'x'; 2000], Vec::new(), b"ok".to_vec()] {
                a.send_to(&p, local(b)).await.expect("send");
            }
        };
        send(&b).await;
        b.recv_loop(&Loop::default(), |p| {
            println!(
                "recv_loop len {} truncated {}",
                p.data().len(),
                p.truncated()
            );
            if p.data() == b"ok" {
                Flow::Stop
            } else {
                Flow::Continue
            }
        })
        .await
        .expect("recv");
        send(&b).await;
        settle(&h).await;
        let mut batch = Batch::new(4, CAPACITY);
        let mut seen = 0;
        b.batch_loop(&Loop::default(), &mut batch, |bt| {
            for p in bt.iter() {
                seen += 1;
                println!(
                    "batch_loop len {} truncated {}",
                    p.data().len(),
                    p.truncated()
                );
            }
            if seen == 3 {
                Flow::Stop
            } else {
                Flow::Continue
            }
        })
        .await
        .expect("batch");
        let s = b.stats();
        println!("packets {} truncated {}", s.packets, s.truncated);
        let big = a.send_to(&vec![0; 70_000], local(&b)).await;
        println!("send 70000: {}", msg(&big.expect_err("too big")));
    });
    expect!(
        r"
        recv_loop len 1472 truncated true
        recv_loop len 0 truncated false
        recv_loop len 2 truncated false
        batch_loop len 1472 truncated true
        batch_loop len 0 truncated false
        batch_loop len 2 truncated false
        packets 6 truncated 2
        send 70000: Message too long
        "
    );
}

fn multicast() {
    run(|h| async move {
        let r1 = Udp::bind(&h, (GROUP, 0).into(), &on_lo(None)).expect("r1");
        let port = r1.local_addr().expect("addr").port();
        let to: SocketAddr = (GROUP, port).into();
        let r2 = Udp::bind(&h, to, &on_lo(None)).expect("r2 shares group and port");
        let s = sender(&h);
        println!(
            "ttl {} loop {}",
            s.mcast_ttl().expect("ttl"),
            s.mcast_loop().expect("loop")
        );
        s.send_to(b"one", to).await.expect("send");
        println!("r1 {}", first(&r1).await);
        println!("r2 {}", first(&r2).await);
        r1.leave(GROUP, &on_lo(None).join).expect("leave");
        s.send_to(b"two", to).await.expect("send");
        println!("r2 {}", first(&r2).await);
        println!(
            "r1 after leave {:?}",
            drain(&h, &r1, Span::milliseconds(20)).await
        );
        let j = Join {
            ifname: Some("nope0".to_owned()),
            source: None,
        };
        let bad = Udp::bind(
            &h,
            (GROUP, 0).into(),
            &Bind {
                join: j,
                ..Bind::default()
            },
        );
        let e = bad.expect_err("unknown interface");
        println!("{:?}: {e}", e.kind());
    });
    expect!(
        r#"
        ttl 0 loop true
        r1 one
        r2 one
        r2 two
        r1 after leave []
        NotFound: join 239.255.42.99 Join { ifname: Some("nope0"), source: None }: no interface nope0
        "#
    );
}

fn source_specific() {
    run(|h| async move {
        let group = Ipv4Addr::new(232, 1, 2, 3);
        let probe = sender(&h);
        probe.connect((group, 9).into()).expect("pick source");
        let std::net::IpAddr::V4(src) = probe.local_addr().expect("addr").ip() else {
            unreachable!()
        };
        let good = Udp::bind(&h, (group, 0).into(), &on_lo(Some(src))).expect("good");
        let port = good.local_addr().expect("addr").port();
        let other = Ipv4Addr::new(10, 255, 255, 1);
        let bad = Udp::bind(&h, (group, port).into(), &on_lo(Some(other))).expect("bad");
        let s = sender(&h);
        s.send_to(b"ssm", (group, port).into()).await.expect("send");
        println!("from our source: {}", first(&good).await);
        println!(
            "from another source: {:?}",
            drain(&h, &bad, Span::milliseconds(20)).await
        );
    });
    expect!(
        r"
        from our source: ssm
        from another source: []
        "
    );
}

fn fairness() {
    run(|h| async move {
        let (a, b) = (Udp::bind_any(&h).expect("a"), Udp::bind_any(&h).expect("b"));
        for i in 0..100u32 {
            a.send_to(&i.to_le_bytes(), local(&b)).await.expect("send");
        }
        settle(&h).await;
        let seen = Rc::new(Cell::new(0));
        let ran_at = Rc::new(RefCell::new(None));
        let (s, r) = (seen.clone(), ran_at.clone());
        drop(h.spawn(async move { *r.borrow_mut() = Some(s.get()) }));
        b.recv_loop(&Loop::default(), |_| {
            seen.set(seen.get() + 1);
            if seen.get() == 100 {
                Flow::Stop
            } else {
                Flow::Continue
            }
        })
        .await
        .expect("recv");
        println!(
            "other task ran after {:?} packets; yields {}",
            ran_at.borrow(),
            b.stats().yields
        );
    });
    expect!(
        r"
        other task ran after Some(12) packets; yields 8
        "
    );
}

fn stop_while_waiting() {
    run(|h| async move {
        let b = Udp::bind_any(&h).expect("b");
        let got = drain(&h, &b, Span::milliseconds(10)).await;
        println!("got {got:?}; waited {}", b.stats().would_block > 0);
        let a = Udp::bind_any(&h).expect("a");
        a.send_to(b"queued", local(&b)).await.expect("send");
        settle(&h).await;
        let stop = Ivar::new();
        let _ = stop.fill(());
        let lp = Loop {
            stop: Some(stop),
            ..Loop::default()
        };
        let mut seen = 0;
        let r = b.recv_loop(&lp, |_| {
            seen += 1;
            Flow::Continue
        });
        println!("stop already set: {:?}, saw {seen}", r.await);
        println!("still queued: {}", first(&b).await);
    });
    expect!(
        r"
        got []; waited true
        stop already set: Ok(()), saw 0
        still queued: queued
        "
    );
}

fn late_packet() {
    run(|h| async move {
        let (a, b) = (Udp::bind_any(&h).expect("a"), Udp::bind_any(&h).expect("b"));
        let to = local(&b);
        let ts = h.time_source();
        drop(h.spawn(async move {
            ts.after(Span::milliseconds(10)).await;
            a.send_to(b"late", to).await.expect("send");
            ts.after(Span::milliseconds(10)).await;
            a.send_to(b"later", to).await.expect("send");
            ts.after(Span::milliseconds(10)).await;
            a.send_to(b"in window", to).await.expect("send");
        }));
        println!("recv_loop {}", first(&b).await);
        let mut batch = Batch::new(8, CAPACITY);
        b.batch_loop(&Loop::default(), &mut batch, |bt| {
            println!("batch_loop {}", text(bt.get(0).data()));
            Flow::Stop
        })
        .await
        .expect("batch");
        println!(
            "stop after 100 ms {:?}",
            drain(&h, &b, Span::milliseconds(100)).await
        );
    });
    expect!(
        r#"
        recv_loop late
        batch_loop later
        stop after 100 ms ["in window"]
        "#
    );
}

fn error_mid_batch() {
    run(|h| async move {
        let (a, b) = (Udp::bind_any(&h).expect("a"), Udp::bind_any(&h).expect("b"));
        a.connect(local(&b)).expect("connect");
        b.send_to(b"p1", local(&a)).await.expect("send");
        b.send_to(b"p2", local(&a)).await.expect("send");
        settle(&h).await;
        drop(b);
        a.send(b"x").await.expect("send");
        settle(&h).await;
        let mut batch = Batch::new(8, CAPACITY);
        let (mut got, mut errs) = (Vec::new(), Vec::new());
        // Linux reports the error before the queued datagrams, macOS after them.
        while got.len() < 2 || errs.is_empty() {
            let r = a
                .batch_loop(&Loop::default(), &mut batch, |bt| {
                    got.extend(bt.iter().map(|p| text(p.data())));
                    if got.len() == 2 {
                        Flow::Stop
                    } else {
                        Flow::Continue
                    }
                })
                .await;
            if let Err(e) = r {
                errs.push(e.kind());
            }
        }
        println!("packets {got:?} errors {errs:?}");
    });
    expect!(
        r#"
        packets ["p1", "p2"] errors [ConnectionRefused]
        "#
    );
}

fn refused() {
    run(|h| async move {
        let a = Udp::bind_any(&h).expect("a");
        let gone = local(&Udp::bind_any(&h).expect("gone"));
        a.connect(gone).expect("connect");
        a.send(b"x").await.expect("send");
        let r = a.recv_loop(&Loop::default(), |_| Flow::Continue).await;
        println!("{:?}", r.map_err(|e| e.kind()));
    });
    expect!(
        r"
        Err(ConnectionRefused)
        "
    );
}

expect_test::main!(
    bind,
    stop_smoke,
    recv_loop,
    batch_loop,
    truncation,
    multicast,
    source_specific,
    fairness,
    stop_while_waiting,
    late_packet,
    error_mid_batch,
    refused,
);
