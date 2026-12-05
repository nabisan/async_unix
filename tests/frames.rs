use async_unix::socket2::{Domain, Socket, Type};
use async_unix::{Config, Runtime, stream};
use bin_prot::frame::FrameError;
use bin_prot::{BinIo, ByteBuf};

#[derive(BinIo, Debug, Clone, PartialEq)]
struct Order {
    id: i64,
    price: f64,
    note: ByteBuf,
}

fn runtime(config: &Config) -> Runtime {
    Runtime::new(config).expect("runtime")
}

#[test]
fn frames_round_trip_and_grow_the_buffer() {
    let config = Config {
        read_buf: 64,
        ..Config::default()
    };
    let mut rt = runtime(&config);
    let h = rt.handle();
    let sent: Vec<Order> = (0..300u32)
        .map(|i| Order {
            id: i64::from(i),
            price: 100.25 + f64::from(i),
            note: ByteBuf(vec![b'x'; (i * 97 % 5000) as usize]),
        })
        .collect();
    let expect = sent.clone();
    let got = rt
        .block_on(async move {
            let (left, right) = Socket::pair(Domain::UNIX, Type::STREAM, None).expect("pair");
            let ((mut r, _w), (_r2, w2)) = (
                stream(&h, left).expect("left"),
                stream(&h, right).expect("right"),
            );
            drop(h.spawn(async move {
                for o in &sent {
                    w2.write_bin_prot(o).expect("write");
                }
                w2.close().await.expect("close");
            }));
            let mut got = Vec::new();
            while let Some(f) = r.read_frame().await.expect("frame") {
                got.push(bin_prot::from_slice::<Order>(f).expect("decode"));
            }
            got
        })
        .expect("runs");
    assert_eq!(got, expect);
}

#[test]
fn header_split_across_reads_and_too_large() {
    let config = Config {
        read_buf: 16,
        read_max: 1024,
        ..Config::default()
    };
    let mut rt = runtime(&config);
    let h = rt.handle();
    rt.block_on(async move {
        let (left, right) = Socket::pair(Domain::UNIX, Type::STREAM, None).expect("pair");
        let ((mut r, _w), (_r2, w2)) = (
            stream(&h, left).expect("left"),
            stream(&h, right).expect("right"),
        );
        let mut bytes = Vec::new();
        bin_prot::frame::write(&7i64, &mut bytes);
        bytes.extend_from_slice(&5000u64.to_le_bytes());
        drop(h.spawn(async move {
            for b in bytes {
                w2.write(&[b]).expect("write");
                w2.flushed().await.expect("flushed");
            }
        }));
        let f = r.read_frame().await.expect("frame").expect("some");
        assert_eq!(bin_prot::from_slice::<i64>(f).expect("decode"), 7);
        match r.read_frame().await {
            Err(FrameError::TooLarge { len, max }) => assert_eq!((len, max), (5000, 1016)),
            other => panic!("expected TooLarge, got {other:?}"),
        }
    })
    .expect("runs");
}
