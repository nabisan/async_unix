use std::net::{Ipv4Addr, SocketAddr, UdpSocket};
use std::time::{Duration, Instant};

use async_unix::{Batch, CAPACITY, Config, Flow, Loop, Runtime, Udp, UdpStats};

const ROUNDS: u32 = 4_000;
const QUEUED: u64 = 128;

fn report(name: &str, spent: Duration, s: Option<UdpStats>) {
    let n = u128::from(QUEUED) * u128::from(ROUNDS);
    let tenths = spent.as_nanos() * 10 / n;
    print!("{name:<36} {:>5}.{} ns/packet", tenths / 10, tenths % 10);
    if let Some(s) = s {
        let per = s.syscalls * 100 / s.packets.max(1);
        print!("  {}.{:02} syscalls/packet", per / 100, per % 100);
    }
    println!();
}

fn any() -> SocketAddr {
    (Ipv4Addr::LOCALHOST, 0).into()
}

struct Filler {
    tx: UdpSocket,
    mx: UdpSocket,
    my: UdpSocket,
}

impl Filler {
    fn new() -> Filler {
        let s = || UdpSocket::bind(any()).expect("bind");
        Filler {
            tx: s(),
            mx: s(),
            my: s(),
        }
    }

    // Loopback delivers in order, so the marker arriving means all packets are queued.
    fn fill(&self, to: SocketAddr) {
        let mut p = [0u8; 64];
        for i in 0..QUEUED {
            p[..8].copy_from_slice(&i.to_le_bytes());
            self.tx.send_to(&p, to).expect("send");
        }
        self.mx
            .send_to(b"m", self.my.local_addr().expect("addr"))
            .expect("marker");
        self.my.recv(&mut p).expect("marker");
    }
}

fn ours(batch: bool) {
    let mut rt = Runtime::new(&Config::default()).expect("runtime");
    let h = rt.handle();
    let (spent, stats) = rt
        .block_on(async move {
            let rx = Udp::bind(&h, any(), &async_unix::Bind::default()).expect("receiver");
            let to = rx.local_addr().expect("addr");
            let filler = Filler::new();
            let (lp, mut slots) = (Loop::default(), Batch::new(32, CAPACITY));
            let mut spent = Duration::ZERO;
            for _ in 0..ROUNDS {
                filler.fill(to);
                let mut got = 0;
                let start = Instant::now();
                if batch {
                    rx.batch_loop(&lp, &mut slots, |bt| {
                        got += bt.len() as u64;
                        if got == QUEUED {
                            Flow::Stop
                        } else {
                            Flow::Continue
                        }
                    })
                    .await
                    .expect("batch");
                } else {
                    rx.recv_loop(&lp, |_| {
                        got += 1;
                        if got == QUEUED {
                            Flow::Stop
                        } else {
                            Flow::Continue
                        }
                    })
                    .await
                    .expect("recv");
                }
                spent += start.elapsed();
            }
            (spent, rx.stats())
        })
        .expect("runs");
    let name = if batch { "batch_loop" } else { "recv_loop" };
    report(name, spent, Some(stats));
}

fn tokio() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .build()
        .expect("tokio");
    let spent = rt.block_on(async {
        let r = tokio::net::UdpSocket::bind(any()).await.expect("bind");
        let to = r.local_addr().expect("addr");
        let f = Filler::new();
        let mut buf = vec![0; CAPACITY];
        let mut spent = Duration::ZERO;
        for _ in 0..ROUNDS {
            f.fill(to);
            let t = Instant::now();
            for _ in 0..QUEUED {
                r.recv_from(&mut buf).await.expect("recv");
            }
            spent += t.elapsed();
        }
        spent
    });
    report("tokio: recv_from", spent, None);
}

fn blocking() {
    let r = UdpSocket::bind(any()).expect("bind");
    let to = r.local_addr().expect("addr");
    let f = Filler::new();
    let mut buf = vec![0; CAPACITY];
    let mut spent = Duration::ZERO;
    for _ in 0..ROUNDS {
        f.fill(to);
        let t = Instant::now();
        for _ in 0..QUEUED {
            r.recv_from(&mut buf).expect("recv");
        }
        spent += t.elapsed();
    }
    report("std: blocking recv_from", spent, None);
}

fn main() {
    println!("{QUEUED} packets of 64 B queued on loopback, then drained; drain time only");
    ours(false);
    ours(true);
    tokio();
    blocking();
}
