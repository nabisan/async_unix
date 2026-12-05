use std::cell::RefCell;
use std::error::Error;
use std::fmt;
use std::future::{Future, poll_fn};
use std::io;
use std::mem;
use std::net::Shutdown;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use async_kernel::{Priority, WaitSlot, Waiters, Wake};

use crate::fd::{Dir, Fd};
use crate::runtime::Handle;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stop {
    ConsumerLeft,
    Error(io::ErrorKind),
    Closed,
}

impl fmt::Display for Stop {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Stop::ConsumerLeft => f.write_str("writer stopped: consumer left"),
            Stop::Error(k) => write!(f, "writer stopped: {k}"),
            Stop::Closed => f.write_str("writer closed"),
        }
    }
}

impl Error for Stop {}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WriterStats {
    pub received: u64,
    pub written: u64,
    pub writes: u64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Open,
    Closing,
    Stopped(Stop),
}

struct State {
    fd: Rc<Fd>,
    buf: Vec<u8>,
    head: usize,
    budget: usize,
    phase: Phase,
    handles: usize,
    stats: WriterStats,
    task: Option<Wake>,
    progress: Waiters,
    woken: Vec<Wake>,
}

impl State {
    fn buffered(&self) -> usize {
        self.buf.len() - self.head
    }

    fn stopped(&self) -> Option<Stop> {
        match self.phase {
            Phase::Stopped(s) => Some(s),
            Phase::Open | Phase::Closing => None,
        }
    }

    fn accept(&mut self, n: usize) -> Result<Option<Wake>, Stop> {
        match self.phase {
            Phase::Open => {}
            Phase::Closing => return Err(Stop::Closed),
            Phase::Stopped(s) => return Err(s),
        }
        if self.head > 0 && self.buf.len() + n > self.buf.capacity() {
            self.buf.drain(..self.head);
            self.head = 0;
        }
        self.stats.received += n as u64;
        Ok(if self.buffered() == 0 {
            self.task.take()
        } else {
            None
        })
    }
}

fn wake_progress(st: &RefCell<State>) {
    let mut woken = {
        let mut s = st.borrow_mut();
        let mut woken = mem::take(&mut s.woken);
        s.progress.take_into(&mut woken);
        woken
    };
    for w in woken.drain(..) {
        w.wake();
    }
    st.borrow_mut().woken = woken;
}

pub struct Writer(Rc<RefCell<State>>);

impl Writer {
    pub(crate) fn new(h: &Handle, fd: Rc<Fd>, budget: usize) -> Writer {
        let st = Rc::new(RefCell::new(State {
            fd,
            buf: Vec::new(),
            head: 0,
            budget,
            phase: Phase::Open,
            handles: 1,
            stats: WriterStats::default(),
            task: None,
            progress: Waiters::default(),
            woken: Vec::new(),
        }));
        drop(h.spawn_with(Priority::Low, flush(st.clone())));
        Writer(st)
    }

    pub fn write(&self, bytes: &[u8]) -> Result<(), Stop> {
        self.write_with(bytes.len(), |b| b.copy_from_slice(bytes))
    }

    pub fn write_with(&self, len: usize, f: impl FnOnce(&mut [u8])) -> Result<(), Stop> {
        let wake = {
            let mut s = self.0.borrow_mut();
            let wake = s.accept(len)?;
            let at = s.buf.len();
            s.buf.resize(at + len, 0);
            f(&mut s.buf[at..]);
            wake
        };
        if let Some(w) = wake {
            w.wake();
        }
        Ok(())
    }

    #[cfg(feature = "bin_prot")]
    pub fn write_bin_prot<T: bin_prot::BinWrite + ?Sized>(&self, v: &T) -> Result<(), Stop> {
        let wake = {
            let mut s = self.0.borrow_mut();
            let wake = s.accept(bin_prot::frame::HEADER + v.size())?;
            bin_prot::frame::write(v, &mut s.buf);
            wake
        };
        if let Some(w) = wake {
            w.wake();
        }
        Ok(())
    }

    pub fn buffered(&self) -> usize {
        self.0.borrow().buffered()
    }

    pub fn stats(&self) -> WriterStats {
        self.0.borrow().stats
    }

    pub fn pushback(&self) -> Wait<'_> {
        Wait::new(&self.0, Until::Pushback)
    }

    pub async fn send(&self, bytes: &[u8]) -> Result<(), Stop> {
        self.write(bytes)?;
        self.pushback().await
    }

    pub fn flushed(&self) -> Wait<'_> {
        let target = self.0.borrow().stats.received;
        Wait::new(&self.0, Until::Flushed(target))
    }

    pub async fn stopped(&self) -> Stop {
        match Wait::new(&self.0, Until::Stopped).await {
            Ok(()) => unreachable!("only a stop completes the wait"),
            Err(s) => s,
        }
    }

    pub async fn close(&self) -> Result<(), Stop> {
        {
            let mut s = self.0.borrow_mut();
            match s.phase {
                Phase::Open => s.phase = Phase::Closing,
                Phase::Closing => {}
                Phase::Stopped(stop) => return Err(stop),
            }
        }
        self.flushed().await?;
        let mut s = self.0.borrow_mut();
        match s.phase {
            Phase::Stopped(stop) => Err(stop),
            Phase::Open | Phase::Closing => {
                let rc = s.fd.socket().shutdown(Shutdown::Write);
                s.phase = Phase::Stopped(Stop::Closed);
                drop(s);
                wake_progress(&self.0);
                rc.map_err(|e| Stop::Error(e.kind()))
            }
        }
    }
}

impl Clone for Writer {
    fn clone(&self) -> Writer {
        self.0.borrow_mut().handles += 1;
        Writer(self.0.clone())
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        let wake = {
            let mut s = self.0.borrow_mut();
            s.handles -= 1;
            if s.handles == 0 { s.task.take() } else { None }
        };
        if let Some(w) = wake {
            w.wake();
        }
    }
}

impl fmt::Debug for Writer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = self.0.borrow();
        f.debug_struct("Writer")
            .field("fd", &s.fd)
            .field("buffered", &s.buffered())
            .field("budget", &s.budget)
            .field("stopped", &s.stopped())
            .field("stats", &s.stats)
            .finish()
    }
}

#[derive(Clone, Copy, Debug)]
enum Until {
    Pushback,
    Flushed(u64),
    Stopped,
}

impl Until {
    fn check(self, s: &State) -> Option<Result<(), Stop>> {
        if let Until::Flushed(target) = self
            && s.stats.written >= target
        {
            return Some(Ok(()));
        }
        if let Some(stop) = s.stopped() {
            return Some(Err(stop));
        }
        match self {
            Until::Pushback => (s.buffered() <= s.budget).then_some(Ok(())),
            Until::Flushed(_) | Until::Stopped => None,
        }
    }
}

pub struct Wait<'a> {
    st: &'a RefCell<State>,
    until: Until,
    slot: WaitSlot,
}

impl<'a> Wait<'a> {
    fn new(st: &'a RefCell<State>, until: Until) -> Wait<'a> {
        Wait {
            st,
            until,
            slot: WaitSlot::default(),
        }
    }
}

impl Future for Wait<'_> {
    type Output = Result<(), Stop>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = &mut *self;
        let mut s = this.st.borrow_mut();
        if let Some(r) = this.until.check(&s) {
            let old = s.progress.cancel(&mut this.slot);
            drop(s);
            drop(old);
            return Poll::Ready(r);
        }
        let old = s.progress.register(&mut this.slot, cx);
        drop(s);
        drop(old);
        Poll::Pending
    }
}

impl Drop for Wait<'_> {
    fn drop(&mut self) {
        let old = self.st.borrow_mut().progress.cancel(&mut self.slot);
        drop(old);
    }
}

impl fmt::Debug for Wait<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Wait")
            .field("until", &self.until)
            .finish_non_exhaustive()
    }
}

fn consumer_left(e: &io::Error) -> bool {
    use io::ErrorKind::{
        BrokenPipe, ConnectionReset, HostUnreachable, NetworkDown, NetworkUnreachable, TimedOut,
    };
    matches!(
        e.kind(),
        BrokenPipe
            | ConnectionReset
            | TimedOut
            | HostUnreachable
            | NetworkUnreachable
            | NetworkDown
    ) || e.raw_os_error() == Some(libc::ENETRESET)
}

async fn flush(st: Rc<RefCell<State>>) {
    loop {
        let more = poll_fn(|cx| {
            let mut s = st.borrow_mut();
            if s.buffered() > 0 && s.stopped().is_none() {
                return Poll::Ready(true);
            }
            if s.handles == 0 || s.stopped().is_some() {
                return Poll::Ready(false);
            }
            let old = s.task.replace(Wake::new(cx));
            drop(s);
            drop(old);
            Poll::Pending
        })
        .await;
        if !more {
            return;
        }
        let fd = st.borrow().fd.clone();
        loop {
            let r = {
                let s = st.borrow();
                fd.write(&s.buf[s.head..])
            };
            match r {
                Ok(n) => {
                    let done = {
                        let mut s = st.borrow_mut();
                        s.head += n;
                        s.stats.written += n as u64;
                        s.stats.writes += 1;
                        if s.head == s.buf.len() {
                            s.buf.clear();
                            s.head = 0;
                        }
                        s.buffered() == 0
                    };
                    wake_progress(&st);
                    if done {
                        break;
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => fd.ready(Dir::Write).await,
                Err(e) => {
                    {
                        let mut s = st.borrow_mut();
                        let stop = if consumer_left(&e) {
                            Stop::ConsumerLeft
                        } else {
                            Stop::Error(e.kind())
                        };
                        s.phase = Phase::Stopped(stop);
                        s.buf = Vec::new();
                        s.head = 0;
                    }
                    wake_progress(&st);
                    return;
                }
            }
        }
    }
}
