use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use async_unix::{Config, Runtime};

fn runtime(threads: usize) -> Runtime {
    Runtime::new(&Config {
        threads,
        ..Config::default()
    })
    .expect("runtime")
}

#[test]
fn returns_the_value() {
    let mut rt = runtime(2);
    let h = rt.handle();
    let v = rt
        .block_on(async move { h.blocking(|| 40 + 2).await })
        .expect("runs");
    assert_eq!(v, 42);
}

#[test]
fn runs_off_the_runtime_thread_and_resumes_on_it() {
    let mut rt = runtime(2);
    let h = rt.handle();
    let me = thread::current().id();
    let (ran, resumed) = rt
        .block_on(async move {
            let ran = h.blocking(|| thread::current().id()).await;
            (ran, thread::current().id())
        })
        .expect("runs");
    assert_ne!(ran, me);
    assert_eq!(resumed, me);
}

#[test]
#[should_panic(expected = "boom")]
fn panic_resumes_on_the_runtime_thread() {
    let mut rt = runtime(1);
    let h = rt.handle();
    rt.block_on(async move { h.blocking(|| -> u32 { panic!("boom") }).await })
        .expect("runs");
}

#[test]
fn each_result_reaches_its_own_future() {
    let mut rt = runtime(4);
    let h = rt.handle();
    rt.block_on(async move {
        let jobs: Vec<_> = (0..1000_u64).map(|i| h.blocking(move || i * i)).collect();
        for (i, job) in (0_u64..).zip(jobs) {
            assert_eq!(job.await, i * i);
        }
    })
    .expect("runs");
    let s = rt.stats();
    assert_eq!((s.jobs, s.in_flight), (1000, 0));
}

#[test]
fn jobs_start_in_submission_order() {
    let mut rt = runtime(1);
    let h = rt.handle();
    let order = Arc::new(Mutex::new(Vec::new()));
    let o = order.clone();
    rt.block_on(async move {
        let jobs: Vec<_> = (0..100)
            .map(|i| {
                let o = o.clone();
                h.blocking(move || o.lock().expect("lock").push(i))
            })
            .collect();
        for job in jobs {
            job.await;
        }
    })
    .expect("runs");
    assert_eq!(*order.lock().expect("lock"), (0..100).collect::<Vec<_>>());
}

#[test]
fn dropped_future_leaves_nothing_waiting() {
    let mut rt = runtime(1);
    let h = rt.handle();
    let v = rt
        .block_on(async move {
            drop(h.blocking(|| 1));
            h.blocking(|| 2).await
        })
        .expect("runs");
    assert_eq!((v, rt.stats().in_flight), (2, 0));
}

#[test]
fn dropping_the_runtime_finishes_queued_jobs() {
    let ran = Arc::new(AtomicBool::new(false));
    let mut rt = runtime(1);
    let h = rt.handle();
    let r = ran.clone();
    rt.block_on(async move {
        drop(h.blocking(move || {
            thread::sleep(Duration::from_millis(20));
            r.store(true, Ordering::Release);
        }));
    })
    .expect("runs");
    drop(rt);
    assert!(ran.load(Ordering::Acquire));
}

#[test]
#[should_panic(expected = "blocking after the runtime was dropped")]
fn blocking_after_the_runtime_is_dropped_panics() {
    let rt = runtime(1);
    let h = rt.handle();
    drop(rt);
    drop(h.blocking(|| ()));
}
