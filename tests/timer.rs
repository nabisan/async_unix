use async_unix::{Config, Runtime};
use expect_test::expect;
use time_ns::{Clock, Span, Time, WallClock};

const SLEEP: Span = Span::milliseconds(500);
const SHIFT: Span = Span::milliseconds(300);
const NEAR: Span = Span::milliseconds(100);

#[derive(Clone, Copy, Debug)]
struct Shifted(Span);

impl Clock for Shifted {
    fn now(&self) -> Time {
        WallClock.now() + self.0
    }
}

fn late(clock: Shifted) -> Span {
    let config = Config {
        max_wait: Span::seconds(2),
        ..Config::default()
    };
    let mut rt = Runtime::with_clock(&config, clock).expect("runtime");
    let h = rt.handle();
    rt.block_on(async move {
        let ts = h.time_source();
        let at = ts.now() + SLEEP;
        ts.at(at).await;
        clock.now() - at
    })
    .expect("runs")
}

fn show(label: &str, clock: Shifted) {
    let late = late(clock);
    println!(
        "{label}: fired after due {}, within 100 ms of due {}",
        late >= Span::ZERO,
        late < NEAR
    );
}

fn clock_behind() {
    show(
        "clock 300 ms behind the wall clock",
        Shifted(Span::ZERO - SHIFT),
    );
    expect!("clock 300 ms behind the wall clock: fired after due true, within 100 ms of due true");
}

fn clock_ahead() {
    show("clock 300 ms ahead of the wall clock", Shifted(SHIFT));
    expect!(
        "clock 300 ms ahead of the wall clock: fired after due true, within 100 ms of due true"
    );
}

fn wall_clock() {
    show("the wall clock", Shifted(Span::ZERO));
    expect!("the wall clock: fired after due true, within 100 ms of due true");
}

expect_test::main!(clock_behind, clock_ahead, wall_clock);
