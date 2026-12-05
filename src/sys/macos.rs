use std::io;
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::ptr;
use std::sync::Arc;

use time_ns::{Span, Time};

use super::{check, owned, timespec};
use crate::fd::{Event, Interest};

pub(crate) struct Poll {
    kq: Arc<OwnedFd>,
    events: Vec<libc::kevent>,
}

fn kev(ident: usize, filter: i16, action: u16, note: u32, data: isize) -> libc::kevent {
    libc::kevent {
        ident,
        filter,
        flags: action,
        fflags: note,
        data,
        udata: ptr::null_mut(),
    }
}

fn submit(kq: &OwnedFd, changes: &[libc::kevent]) -> io::Result<()> {
    let n = i32::try_from(changes.len()).expect("few changes");
    // SAFETY: changes is valid for n entries; no event buffer is passed.
    check(unsafe {
        libc::kevent(
            kq.as_raw_fd(),
            changes.as_ptr(),
            n,
            ptr::null_mut(),
            0,
            ptr::null(),
        )
    })
    .map(drop)
}

impl Poll {
    pub(crate) fn new(max_events: usize) -> io::Result<Poll> {
        // SAFETY: no arguments.
        let kq = owned(unsafe { libc::kqueue() })?;
        // SAFETY: kq is open; constant flag.
        check(unsafe { libc::fcntl(kq.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) })?;
        submit(
            &kq,
            &[kev(
                0,
                libc::EVFILT_USER,
                libc::EV_ADD | libc::EV_CLEAR,
                0,
                0,
            )],
        )?;
        Ok(Poll {
            kq: Arc::new(kq),
            events: vec![kev(0, 0, 0, 0, 0); max_events.max(1)],
        })
    }

    pub(crate) fn waker(&self) -> Arc<OwnedFd> {
        self.kq.clone()
    }

    pub(crate) fn set(&self, fd: RawFd, had: Interest, want: Interest) -> io::Result<()> {
        let ident = fd.cast_unsigned() as usize;
        let flag = |on: bool| if on { libc::EV_ADD } else { libc::EV_DELETE };
        let mut changes = [kev(0, 0, 0, 0, 0); 2];
        let mut n = 0;
        if had.read != want.read {
            changes[n] = kev(ident, libc::EVFILT_READ, flag(want.read), 0, 0);
            n += 1;
        }
        if had.write != want.write {
            changes[n] = kev(ident, libc::EVFILT_WRITE, flag(want.write), 0, 0);
            n += 1;
        }
        submit(&self.kq, &changes[..n])
    }

    pub(crate) fn arm(&self, at: Time) -> io::Result<()> {
        let fflags = libc::NOTE_ABSOLUTE | libc::NOTE_NSECONDS | libc::NOTE_CRITICAL;
        let ns = isize::try_from(at.unix_ns().max(1)).expect("64-bit isize");
        submit(
            &self.kq,
            &[kev(
                0,
                libc::EVFILT_TIMER,
                libc::EV_ADD | libc::EV_ONESHOT,
                fflags,
                ns,
            )],
        )
    }

    pub(crate) fn wait(&mut self, timeout: Span, out: &mut Vec<Event>) -> io::Result<bool> {
        let ts = timespec(timeout.ns().max(0));
        let cap = i32::try_from(self.events.len()).unwrap_or(i32::MAX);
        // SAFETY: the buffer holds cap events; ts lives for the call.
        let rc = unsafe {
            libc::kevent(
                self.kq.as_raw_fd(),
                ptr::null(),
                0,
                self.events.as_mut_ptr(),
                cap,
                &raw const ts,
            )
        };
        let n = match check(rc) {
            Ok(n) => n.cast_unsigned() as usize,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => 0,
            Err(e) => return Err(e),
        };
        let mut woke = false;
        for ev in &self.events[..n] {
            let err = ev.flags & libc::EV_EOF != 0;
            let fd = || RawFd::try_from(ev.ident).expect("ident is a descriptor");
            match ev.filter {
                libc::EVFILT_USER => woke = true,
                libc::EVFILT_READ => out.push(Event {
                    fd: fd(),
                    read: true,
                    write: err,
                }),
                libc::EVFILT_WRITE => out.push(Event {
                    fd: fd(),
                    read: err,
                    write: true,
                }),
                _ => {}
            }
        }
        Ok(woke)
    }
}

pub(crate) fn wake(kq: &OwnedFd) {
    let rc = submit(kq, &[kev(0, libc::EVFILT_USER, 0, libc::NOTE_TRIGGER, 0)]);
    debug_assert!(rc.is_ok(), "EVFILT_USER trigger failed");
}

pub(crate) fn drain(_: &OwnedFd) {}

pub(crate) fn recv_batch(
    fd: RawFd,
    buf: &mut [u8],
    stride: usize,
    cap: usize,
    s: &mut super::Slots,
) -> io::Result<(usize, u64)> {
    if let Some(e) = s.pending.take() {
        return Err(e);
    }
    let mut calls = 0;
    for i in 0..s.len() {
        let off = i * stride;
        calls += 1;
        match super::recv_one(fd, &mut buf[off..off + cap], &mut s.addrs[i]) {
            Ok((len, truncated)) => {
                s.lens[i] = len;
                s.truncated[i] = truncated;
            }
            Err(e) if i == 0 => return Err(e),
            Err(e) => {
                if e.kind() != io::ErrorKind::WouldBlock {
                    s.pending = Some(e);
                }
                return Ok((i, calls));
            }
        }
    }
    Ok((s.len(), calls))
}
