use std::cell::{Cell, RefCell};
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::future::Future;
use std::panic::{self, AssertUnwindSafe};
use std::pin::Pin;
use std::sync::{Arc, Condvar, Mutex};
use std::task::{Context, Poll};
use std::thread::{self, JoinHandle};

use async_kernel::{Ivar, IvarRead};

use crate::fd::WakeFd;
use crate::inbox::Inbox;

type Slot<T> = Mutex<Option<thread::Result<T>>>;

struct Job {
    id: u64,
    run: Box<dyn FnOnce() + Send>,
}

#[derive(Default)]
struct Queue {
    jobs: VecDeque<Job>,
    closed: bool,
}

struct Shared {
    queue: Mutex<Queue>,
    ready: Condvar,
    inbox: Inbox,
}

impl Shared {
    fn work(&self) {
        loop {
            let job = {
                let mut q = self.queue.lock().expect("pool lock");
                loop {
                    if let Some(job) = q.jobs.pop_front() {
                        break job;
                    }
                    if q.closed {
                        return;
                    }
                    q = self.ready.wait(q).expect("pool lock");
                }
            };
            (job.run)();
            self.inbox.push(job.id);
        }
    }
}

pub(crate) struct Pool {
    shared: Arc<Shared>,
    threads: usize,
    workers: RefCell<Vec<JoinHandle<()>>>,
    waiting: RefCell<HashMap<u64, Ivar<()>>>,
    done: RefCell<Vec<u64>>,
    next_id: Cell<u64>,
    jobs: Cell<u64>,
    queue_max: Cell<u64>,
}

impl Pool {
    pub(crate) fn new(threads: usize, waker: Arc<WakeFd>) -> Pool {
        assert!(threads > 0, "Config::threads must be positive");
        Pool {
            shared: Arc::new(Shared {
                queue: Mutex::new(Queue::default()),
                ready: Condvar::new(),
                inbox: Inbox::new(waker),
            }),
            threads,
            workers: RefCell::new(Vec::new()),
            waiting: RefCell::new(HashMap::new()),
            done: RefCell::new(Vec::new()),
            next_id: Cell::new(0),
            jobs: Cell::new(0),
            queue_max: Cell::new(0),
        }
    }

    pub(crate) fn submit<T: Send + 'static>(
        &self,
        f: impl FnOnce() -> T + Send + 'static,
    ) -> Blocking<T> {
        let id = self.next_id.get();
        self.next_id.set(id + 1);
        let slot = Arc::new(Mutex::new(None));
        let fill = slot.clone();
        let run = Box::new(move || {
            let r = panic::catch_unwind(AssertUnwindSafe(f));
            *fill.lock().expect("slot lock") = Some(r);
        });
        let ivar = Ivar::new();
        let done = ivar.read();
        self.waiting.borrow_mut().insert(id, ivar);
        let depth = {
            let mut q = self.shared.queue.lock().expect("pool lock");
            assert!(!q.closed, "blocking after the runtime was dropped");
            q.jobs.push_back(Job { id, run });
            q.jobs.len()
        };
        self.start();
        self.shared.ready.notify_one();
        self.jobs.set(self.jobs.get() + 1);
        self.queue_max
            .set(self.queue_max.get().max(depth.try_into().expect("u64")));
        Blocking { done, slot }
    }

    fn start(&self) {
        let mut workers = self.workers.borrow_mut();
        if !workers.is_empty() {
            return;
        }
        for i in 0..self.threads {
            let shared = self.shared.clone();
            let w = thread::Builder::new()
                .name(format!("async_unix-{i}"))
                .spawn(move || shared.work())
                .expect("spawn pool thread");
            workers.push(w);
        }
    }

    pub(crate) fn complete(&self) {
        if self.waiting.borrow().is_empty() {
            return;
        }
        let mut done = self.done.borrow_mut();
        self.shared.inbox.drain(&mut done);
        for id in done.drain(..) {
            let ivar = self
                .waiting
                .borrow_mut()
                .remove(&id)
                .expect("completed job is waiting");
            ivar.fill(()).expect("job completes once");
        }
    }

    pub(crate) fn jobs(&self) -> u64 {
        self.jobs.get()
    }

    pub(crate) fn in_flight(&self) -> u64 {
        self.waiting.borrow().len().try_into().expect("u64")
    }

    pub(crate) fn queue_max(&self) -> u64 {
        self.queue_max.get()
    }

    pub(crate) fn close(&self) {
        self.shared.queue.lock().expect("pool lock").closed = true;
        self.shared.ready.notify_all();
        for w in self.workers.borrow_mut().drain(..) {
            w.join().expect("pool thread");
        }
    }
}

pub struct Blocking<T> {
    done: IvarRead<()>,
    slot: Arc<Slot<T>>,
}

impl<T> Future for Blocking<T> {
    type Output = T;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T> {
        if Pin::new(&mut self.done).poll(cx).is_pending() {
            return Poll::Pending;
        }
        let r = self.slot.lock().expect("slot lock").take();
        match r.expect("Blocking polled after completion") {
            Ok(v) => Poll::Ready(v),
            Err(p) => panic::resume_unwind(p),
        }
    }
}

impl<T> fmt::Debug for Blocking<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Blocking").finish_non_exhaustive()
    }
}
