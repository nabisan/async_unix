use std::cell::{Cell, RefCell};
use std::fmt;
use std::future::Future;
use std::io::{self, Read};
use std::mem;
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};

use async_kernel::{WaitSlot, Waiters, Wake};
use socket2::Socket;
use time_ns::{Span, Time};

use crate::sys;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Interest {
    pub(crate) read: bool,
    pub(crate) write: bool,
}

impl Interest {
    pub(crate) fn any(self) -> bool {
        self.read || self.write
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Event {
    pub(crate) fd: RawFd,
    pub(crate) read: bool,
    pub(crate) write: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Dir {
    Read,
    Write,
}

#[derive(Default)]
struct Slot {
    read: Waiters,
    write: Waiters,
    registered: Interest,
    queued: bool,
}

impl Slot {
    fn waiters(&mut self, dir: Dir) -> &mut Waiters {
        match dir {
            Dir::Read => &mut self.read,
            Dir::Write => &mut self.write,
        }
    }

    fn want(&self) -> Interest {
        Interest {
            read: !self.read.is_empty(),
            write: !self.write.is_empty(),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    pub turns: u64,
    pub waits: u64,
    pub ctl: u64,
    pub arms: u64,
    pub wakes: u64,
    pub jobs: u64,
    pub in_flight: u64,
    pub queue_max: u64,
}

pub(crate) struct WakeFd {
    fd: Arc<OwnedFd>,
    pending: AtomicBool,
}

impl WakeFd {
    pub(crate) fn wake(&self) {
        if !self.pending.swap(true, Ordering::AcqRel) {
            sys::wake(&self.fd);
        }
    }

    fn clear(&self, woke: bool) {
        if woke || self.pending.load(Ordering::Acquire) {
            if woke {
                sys::drain(&self.fd);
            }
            self.pending.store(false, Ordering::Release);
        }
    }
}

pub(crate) struct Io {
    poll: RefCell<sys::Poll>,
    waker: Arc<WakeFd>,
    fds: RefCell<Vec<Option<Slot>>>,
    changed: RefCell<Vec<RawFd>>,
    events: RefCell<Vec<Event>>,
    woken: RefCell<Vec<Wake>>,
    timer_at: Cell<Option<Time>>,
    pub(crate) stats: Cell<Stats>,
}

impl Io {
    pub(crate) fn new(max_events: usize) -> io::Result<Io> {
        let poll = sys::Poll::new(max_events)?;
        let waker = Arc::new(WakeFd {
            fd: poll.waker(),
            pending: AtomicBool::new(false),
        });
        Ok(Io {
            poll: RefCell::new(poll),
            waker,
            fds: RefCell::new(Vec::new()),
            changed: RefCell::new(Vec::new()),
            events: RefCell::new(Vec::with_capacity(max_events)),
            woken: RefCell::new(Vec::new()),
            timer_at: Cell::new(None),
            stats: Cell::new(Stats::default()),
        })
    }

    pub(crate) fn waker(&self) -> Arc<WakeFd> {
        self.waker.clone()
    }

    fn count(&self, f: impl FnOnce(&mut Stats)) {
        let mut s = self.stats.get();
        f(&mut s);
        self.stats.set(s);
    }

    fn add(&self, fd: RawFd) {
        let i = usize::try_from(fd).expect("descriptor is non-negative");
        let mut fds = self.fds.borrow_mut();
        if fds.len() <= i {
            fds.resize_with(i + 1, || None);
        }
        assert!(fds[i].is_none(), "descriptor {fd} registered twice");
        fds[i] = Some(Slot::default());
    }

    fn remove(&self, fd: RawFd) {
        let slot = self.fds.borrow_mut()[usize::try_from(fd).expect("descriptor")].take();
        let Some(mut slot) = slot else { return };
        if slot.registered.any() {
            let rc = self
                .poll
                .borrow()
                .set(fd, slot.registered, Interest::default());
            debug_assert!(rc.is_ok(), "deregister {fd}: {rc:?}");
            self.count(|s| s.ctl += 1);
        }
        let mut woken = Vec::new();
        slot.read.take_into(&mut woken);
        slot.write.take_into(&mut woken);
        drop(slot);
        for w in woken {
            w.wake();
        }
    }

    pub(crate) fn sync(&self) -> io::Result<()> {
        let mut changed = self.changed.borrow_mut();
        if changed.is_empty() {
            return Ok(());
        }
        let mut fds = self.fds.borrow_mut();
        let poll = self.poll.borrow();
        let mut ctl = 0;
        for fd in changed.drain(..) {
            let Some(Some(slot)) = fds.get_mut(usize::try_from(fd).expect("descriptor")) else {
                continue;
            };
            slot.queued = false;
            let want = slot.want();
            if want != slot.registered {
                poll.set(fd, slot.registered, want)?;
                slot.registered = want;
                ctl += 1;
            }
        }
        self.count(|s| s.ctl += ctl);
        Ok(())
    }

    pub(crate) fn arm(&self, at: Time) -> io::Result<()> {
        if self.timer_at.get() != Some(at) {
            self.poll.borrow().arm(at)?;
            self.timer_at.set(Some(at));
            self.count(|s| s.arms += 1);
        }
        Ok(())
    }

    pub(crate) fn wait(&self, timeout: Span) -> io::Result<usize> {
        let mut events = self.events.borrow_mut();
        events.clear();
        let woke = self.poll.borrow_mut().wait(timeout, &mut events)?;
        self.waker.clear(woke);
        self.count(|s| {
            s.waits += u64::from(timeout > Span::ZERO);
            s.wakes += u64::from(woke);
        });
        let mut woken = mem::take(&mut *self.woken.borrow_mut());
        {
            let mut fds = self.fds.borrow_mut();
            let mut changed = self.changed.borrow_mut();
            for dir in [Dir::Write, Dir::Read] {
                for ev in events.iter() {
                    let ready = match dir {
                        Dir::Read => ev.read,
                        Dir::Write => ev.write,
                    };
                    let Some(Some(slot)) = fds.get_mut(usize::try_from(ev.fd).expect("descriptor"))
                    else {
                        continue;
                    };
                    if ready && !slot.waiters(dir).is_empty() {
                        slot.waiters(dir).take_into(&mut woken);
                        if !slot.queued {
                            slot.queued = true;
                            changed.push(ev.fd);
                        }
                    }
                }
            }
        }
        let n = events.len();
        drop(events);
        for w in woken.drain(..) {
            w.wake();
        }
        *self.woken.borrow_mut() = woken;
        Ok(n)
    }

    fn register(&self, fd: RawFd, dir: Dir, slot: &mut WaitSlot, cx: &Context<'_>) -> Option<Wake> {
        let mut fds = self.fds.borrow_mut();
        let s = fds[usize::try_from(fd).expect("descriptor")]
            .as_mut()
            .expect("registered descriptor");
        let first = s.waiters(dir).is_empty();
        let old = s.waiters(dir).register(slot, cx);
        if first && !s.queued {
            s.queued = true;
            self.changed.borrow_mut().push(fd);
        }
        old
    }

    fn is_waiting(&self, fd: RawFd, dir: Dir, slot: &WaitSlot) -> bool {
        let mut fds = self.fds.borrow_mut();
        fds[usize::try_from(fd).expect("descriptor")]
            .as_mut()
            .is_some_and(|s| s.waiters(dir).is_waiting(slot))
    }

    fn cancel(&self, fd: RawFd, dir: Dir, slot: &mut WaitSlot) -> Option<Wake> {
        let mut fds = self.fds.borrow_mut();
        let s = fds[usize::try_from(fd).expect("descriptor")].as_mut()?;
        let old = s.waiters(dir).cancel(slot);
        if s.waiters(dir).is_empty() && !s.queued {
            s.queued = true;
            self.changed.borrow_mut().push(fd);
        }
        old
    }
}

pub(crate) struct Fd {
    io: Rc<Io>,
    sock: Socket,
    raw: RawFd,
}

impl Fd {
    pub(crate) fn new(io: &Rc<Io>, sock: Socket) -> io::Result<Fd> {
        sock.set_nonblocking(true)?;
        let raw = sock.as_raw_fd();
        io.add(raw);
        Ok(Fd {
            io: io.clone(),
            sock,
            raw,
        })
    }

    pub(crate) fn socket(&self) -> &Socket {
        &self.sock
    }

    pub(crate) fn raw(&self) -> RawFd {
        self.raw
    }

    pub(crate) fn ready(&self, dir: Dir) -> Ready<'_> {
        Ready {
            fd: self,
            dir,
            slot: WaitSlot::default(),
            armed: false,
        }
    }

    pub(crate) fn read(&self, buf: &mut [u8]) -> io::Result<usize> {
        loop {
            match (&self.sock).read(buf) {
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                r => return r,
            }
        }
    }

    pub(crate) fn write(&self, buf: &[u8]) -> io::Result<usize> {
        #[cfg(target_os = "linux")]
        let flags = libc::MSG_NOSIGNAL;
        #[cfg(not(target_os = "linux"))]
        let flags = 0;
        loop {
            match self.sock.send_with_flags(buf, flags) {
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                r => return r,
            }
        }
    }
}

impl Drop for Fd {
    fn drop(&mut self) {
        self.io.remove(self.raw);
    }
}

impl fmt::Debug for Fd {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Fd")
            .field("fd", &self.raw)
            .finish_non_exhaustive()
    }
}

pub(crate) struct Ready<'a> {
    fd: &'a Fd,
    dir: Dir,
    slot: WaitSlot,
    armed: bool,
}

impl Future for Ready<'_> {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = &mut *self;
        let (io, fd) = (&this.fd.io, this.fd.raw);
        if this.armed && !io.is_waiting(fd, this.dir, &this.slot) {
            this.armed = false;
            return Poll::Ready(());
        }
        let old = io.register(fd, this.dir, &mut this.slot, cx);
        this.armed = true;
        drop(old);
        Poll::Pending
    }
}

impl Drop for Ready<'_> {
    fn drop(&mut self) {
        if self.armed {
            let old = self.fd.io.cancel(self.fd.raw, self.dir, &mut self.slot);
            drop(old);
        }
    }
}
