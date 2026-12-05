use std::io;
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::ptr;
use std::sync::Arc;

use time_ns::{Span, Time};

use super::{check, owned, timespec};
use crate::fd::{Event, Interest};

const TIMER: u64 = u64::MAX;
const WAKE: u64 = u64::MAX - 1;
pub(crate) struct Poll {
    ep: OwnedFd,
    timer: OwnedFd,
    wake: Arc<OwnedFd>,
    events: Vec<libc::epoll_event>,
}

fn bits(flags: libc::c_int) -> u32 {
    flags.cast_unsigned()
}

fn ctl(ep: &OwnedFd, op: libc::c_int, fd: RawFd, events: u32, token: u64) -> io::Result<()> {
    let mut ev = libc::epoll_event { events, u64: token };
    // SAFETY: ev lives for the call; the kernel copies it.
    check(unsafe { libc::epoll_ctl(ep.as_raw_fd(), op, fd, &raw mut ev) }).map(drop)
}

impl Poll {
    pub(crate) fn new(max_events: usize) -> io::Result<Poll> {
        // SAFETY: syscalls with constant flags, no pointers.
        let ep = owned(unsafe { libc::epoll_create1(libc::EPOLL_CLOEXEC) })?;
        // SAFETY: as above.
        let timer = owned(unsafe {
            libc::timerfd_create(libc::CLOCK_REALTIME, libc::TFD_NONBLOCK | libc::TFD_CLOEXEC)
        })?;
        // SAFETY: as above.
        let wake = owned(unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) })?;
        ctl(
            &ep,
            libc::EPOLL_CTL_ADD,
            timer.as_raw_fd(),
            bits(libc::EPOLLIN | libc::EPOLLET),
            TIMER,
        )?;
        ctl(
            &ep,
            libc::EPOLL_CTL_ADD,
            wake.as_raw_fd(),
            bits(libc::EPOLLIN),
            WAKE,
        )?;
        Ok(Poll {
            ep,
            timer,
            wake: Arc::new(wake),
            events: vec![libc::epoll_event { events: 0, u64: 0 }; max_events.max(1)],
        })
    }

    pub(crate) fn waker(&self) -> Arc<OwnedFd> {
        self.wake.clone()
    }

    pub(crate) fn set(&self, fd: RawFd, had: Interest, want: Interest) -> io::Result<()> {
        let op = match (had.any(), want.any()) {
            (false, false) => return Ok(()),
            (false, true) => libc::EPOLL_CTL_ADD,
            (true, true) => libc::EPOLL_CTL_MOD,
            (true, false) => libc::EPOLL_CTL_DEL,
        };
        let mut events = 0;
        if want.read {
            events |= libc::EPOLLIN;
        }
        if want.write {
            events |= libc::EPOLLOUT;
        }
        ctl(
            &self.ep,
            op,
            fd,
            bits(events),
            u64::from(fd.cast_unsigned()),
        )
    }

    pub(crate) fn arm(&self, at: Time) -> io::Result<()> {
        let spec = libc::itimerspec {
            it_interval: timespec(0),
            it_value: timespec(at.unix_ns().max(1)),
        };
        // SAFETY: spec lives for the call; the old value is not requested.
        check(unsafe {
            libc::timerfd_settime(
                self.timer.as_raw_fd(),
                libc::TFD_TIMER_ABSTIME,
                &raw const spec,
                std::ptr::null_mut(),
            )
        })
        .map(drop)
    }

    pub(crate) fn wait(&mut self, timeout: Span, out: &mut Vec<Event>) -> io::Result<bool> {
        let ms = if timeout <= Span::ZERO {
            0
        } else {
            i32::try_from(timeout.ns().saturating_add(999_999) / 1_000_000).unwrap_or(i32::MAX)
        };
        let cap = i32::try_from(self.events.len()).unwrap_or(i32::MAX);
        // SAFETY: the buffer holds cap events and outlives the call.
        let rc =
            unsafe { libc::epoll_wait(self.ep.as_raw_fd(), self.events.as_mut_ptr(), cap, ms) };
        let n = match check(rc) {
            Ok(n) => n.cast_unsigned() as usize,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => 0,
            Err(e) => return Err(e),
        };
        let mut woke = false;
        for ev in &self.events[..n] {
            let (flags, token) = (ev.events, ev.u64);
            match token {
                TIMER => {}
                WAKE => woke = true,
                fd => {
                    let err = flags & bits(libc::EPOLLHUP | libc::EPOLLERR) != 0;
                    out.push(Event {
                        fd: RawFd::try_from(fd).expect("token is a descriptor"),
                        read: err || flags & bits(libc::EPOLLIN | libc::EPOLLRDHUP) != 0,
                        write: err || flags & bits(libc::EPOLLOUT) != 0,
                    });
                }
            }
        }
        Ok(woke)
    }
}

pub(crate) fn wake(fd: &OwnedFd) {
    let one = 1u64;
    // SAFETY: writes the 8 bytes of a live u64.
    let rc = unsafe { libc::write(fd.as_raw_fd(), (&raw const one).cast(), 8) };
    debug_assert!(rc == 8, "eventfd write failed");
}

pub(crate) fn drain(fd: &OwnedFd) {
    let mut n = 0u64;
    // SAFETY: reads at most 8 bytes into a live u64.
    let rc = unsafe { libc::read(fd.as_raw_fd(), (&raw mut n).cast(), 8) };
    debug_assert!(
        rc == 8 || io::Error::last_os_error().kind() == io::ErrorKind::WouldBlock,
        "eventfd read failed"
    );
}

pub(crate) fn recv_batch(
    fd: RawFd,
    buf: &mut [u8],
    stride: usize,
    cap: usize,
    s: &mut super::Slots,
) -> io::Result<(usize, u64)> {
    let n = s.len();
    assert!(n > 0 && cap <= stride && buf.len() >= (n - 1) * stride + cap);
    let base = buf.as_mut_ptr();
    for i in 0..n {
        s.iovs[i] = libc::iovec {
            iov_base: base.wrapping_add(i * stride).cast(),
            iov_len: cap,
        };
        let h = &mut s.hdrs[i].msg_hdr;
        h.msg_name = (&raw mut s.addrs[i].storage).cast();
        h.msg_namelen = super::storage_len();
        h.msg_iov = &raw mut s.iovs[i];
        h.msg_iovlen = 1;
        h.msg_flags = 0;
    }
    let vlen = libc::c_uint::try_from(n).expect("batch count fits c_uint");
    loop {
        // SAFETY: every header points at its own iovec, address and slice of buf, all live.
        let rc = unsafe { libc::recvmmsg(fd, s.hdrs.as_mut_ptr(), vlen, 0, ptr::null_mut()) };
        if rc >= 0 {
            let k = rc.cast_unsigned() as usize;
            assert!(k <= n, "recvmmsg returned {k} of {n}");
            for i in 0..k {
                let h = &s.hdrs[i];
                s.lens[i] = h.msg_len as usize;
                s.truncated[i] = h.msg_hdr.msg_flags & libc::MSG_TRUNC != 0;
                s.addrs[i].len = h.msg_hdr.msg_namelen;
            }
            return Ok((k, 1));
        }
        let e = io::Error::last_os_error();
        if e.kind() != io::ErrorKind::Interrupted {
            return Err(e);
        }
    }
}
