use std::cell::Cell;
use std::fmt;
use std::future::{Future, poll_fn};
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::pin::pin;
use std::task::Poll;

use async_kernel::Ivar;
use socket2::{Domain, Protocol, SockAddr, Socket, Type};

use crate::fd::{Dir, Fd};
use crate::runtime::Handle;
use crate::sys;

pub const CAPACITY: usize = 1472;

#[derive(Clone, Debug)]
pub struct Bind {
    pub reuse_addr: bool,
    pub recv_buffer: Option<usize>,
    pub join: Join,
}

impl Default for Bind {
    fn default() -> Bind {
        Bind {
            reuse_addr: true,
            recv_buffer: None,
            join: Join::default(),
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct Join {
    pub ifname: Option<String>,
    pub source: Option<Ipv4Addr>,
}

#[derive(Clone, Debug)]
pub struct Loop {
    pub capacity: usize,
    pub max_ready: usize,
    pub stop: Option<Ivar<()>>,
}

impl Default for Loop {
    fn default() -> Loop {
        Loop {
            capacity: CAPACITY,
            max_ready: 12,
            stop: None,
        }
    }
}

impl Loop {
    fn stopped(&self) -> bool {
        self.stop.as_ref().is_some_and(Ivar::is_full)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Flow {
    Continue,
    Stop,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct UdpStats {
    pub packets: u64,
    pub syscalls: u64,
    pub would_block: u64,
    pub yields: u64,
    pub truncated: u64,
}

pub struct Packet<'a> {
    data: &'a [u8],
    addr: &'a sys::Addr,
    truncated: bool,
}

impl<'a> Packet<'a> {
    pub fn data(&self) -> &'a [u8] {
        self.data
    }

    pub fn from(&self) -> SocketAddr {
        self.addr.get().expect("udp source is an inet address")
    }

    pub fn truncated(&self) -> bool {
        self.truncated
    }
}

impl fmt::Debug for Packet<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Packet")
            .field("len", &self.data.len())
            .field("from", &self.addr.get())
            .field("truncated", &self.truncated)
            .finish()
    }
}

pub struct Batch {
    buf: Vec<u8>,
    stride: usize,
    cap: usize,
    slots: sys::Slots,
    len: usize,
}

impl Batch {
    pub fn new(count: usize, capacity: usize) -> Batch {
        assert!(count > 0 && capacity > 0, "batch of {count} × {capacity}");
        let stride = if capacity <= 2048 { 2048 } else { capacity };
        Batch {
            buf: vec![0; count * stride],
            stride,
            cap: capacity,
            slots: sys::Slots::new(count),
            len: 0,
        }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn get(&self, i: usize) -> Packet<'_> {
        assert!(i < self.len, "packet {i} of {}", self.len);
        let off = i * self.stride;
        Packet {
            data: &self.buf[off..off + self.slots.lens[i]],
            addr: &self.slots.addrs[i],
            truncated: self.slots.truncated[i],
        }
    }

    pub fn iter(&self) -> impl Iterator<Item = Packet<'_>> {
        (0..self.len).map(|i| self.get(i))
    }
}

impl fmt::Debug for Batch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Batch")
            .field("count", &self.slots.len())
            .field("capacity", &self.cap)
            .field("len", &self.len)
            .finish_non_exhaustive()
    }
}

fn join_err(e: &io::Error, what: &str, group: Ipv4Addr, j: &Join) -> io::Error {
    io::Error::new(e.kind(), format!("{what} {group} {j:?}: {e}"))
}

fn membership(sock: &Socket, group: Ipv4Addr, j: &Join, join: bool) -> io::Result<()> {
    let what = if join { "join" } else { "leave" };
    let interface = match &j.ifname {
        Some(name) => sys::if_addr_v4(name).map_err(|e| join_err(&e, what, group, j))?,
        None => Ipv4Addr::UNSPECIFIED,
    };
    #[cfg(target_os = "linux")]
    sock.set_multicast_all_v4(false)?;
    let r = match (j.source, join) {
        (None, true) => sock.join_multicast_v4(&group, &interface),
        (None, false) => sock.leave_multicast_v4(&group, &interface),
        (Some(s), true) => sock.join_ssm_v4(&s, &group, &interface),
        (Some(s), false) => sock.leave_ssm_v4(&s, &group, &interface),
    };
    r.map_err(|e| join_err(&e, what, group, j))
}

pub struct Udp {
    kernel: async_kernel::Handle,
    fd: Fd,
    stats: Cell<UdpStats>,
}

impl Udp {
    pub fn bind(h: &Handle, addr: SocketAddr, b: &Bind) -> io::Result<Udp> {
        let sock = Socket::new(Domain::for_address(addr), Type::DGRAM, Some(Protocol::UDP))?;
        sock.set_reuse_address(b.reuse_addr)?;
        if let Some(n) = b.recv_buffer {
            sock.set_recv_buffer_size(n)?;
        }
        match addr.ip() {
            IpAddr::V4(g) if g.is_multicast() => membership(&sock, g, &b.join, true)?,
            IpAddr::V6(g) if g.is_multicast() => {
                return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    format!("IPv6 multicast {g}"),
                ));
            }
            _ => {}
        }
        sock.bind(&addr.into())?;
        Ok(Udp {
            kernel: h.kernel().clone(),
            fd: Fd::new(&h.io, sock)?,
            stats: Cell::new(UdpStats::default()),
        })
    }

    pub fn bind_any(h: &Handle) -> io::Result<Udp> {
        let b = Bind {
            reuse_addr: false,
            ..Bind::default()
        };
        Udp::bind(h, (Ipv4Addr::UNSPECIFIED, 0).into(), &b)
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.fd
            .socket()
            .local_addr()?
            .as_socket()
            .ok_or_else(|| io::Error::other("udp socket has no inet address"))
    }

    pub fn connect(&self, addr: SocketAddr) -> io::Result<()> {
        self.fd.socket().connect(&addr.into())
    }

    pub fn recv_buffer_size(&self) -> io::Result<usize> {
        self.fd.socket().recv_buffer_size()
    }

    pub fn stats(&self) -> UdpStats {
        self.stats.get()
    }

    fn count(&self, f: impl FnOnce(&mut UdpStats)) {
        let mut s = self.stats.get();
        f(&mut s);
        self.stats.set(s);
    }

    pub fn send_to_now(&self, buf: &[u8], addr: SocketAddr) -> io::Result<()> {
        let to = SockAddr::from(addr);
        loop {
            match self.fd.socket().send_to(buf, &to) {
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                r => return r.map(drop),
            }
        }
    }

    pub async fn send_to(&self, buf: &[u8], addr: SocketAddr) -> io::Result<()> {
        loop {
            match self.send_to_now(buf, addr) {
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    self.count(|s| s.would_block += 1);
                    self.fd.ready(Dir::Write).await;
                }
                r => return r,
            }
        }
    }

    pub fn send_now(&self, buf: &[u8]) -> io::Result<()> {
        self.fd.write(buf).map(drop)
    }

    pub async fn send(&self, buf: &[u8]) -> io::Result<()> {
        loop {
            match self.send_now(buf) {
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    self.count(|s| s.would_block += 1);
                    self.fd.ready(Dir::Write).await;
                }
                r => return r,
            }
        }
    }

    async fn readable(&self, stop: Option<&Ivar<()>>) -> bool {
        self.count(|s| s.would_block += 1);
        let mut ready = pin!(self.fd.ready(Dir::Read));
        let Some(stop) = stop else {
            ready.await;
            return false;
        };
        let mut stop = pin!(stop.read());
        poll_fn(|cx| {
            if stop.as_mut().poll(cx).is_ready() {
                Poll::Ready(true)
            } else if ready.as_mut().poll(cx).is_ready() {
                Poll::Ready(false)
            } else {
                Poll::Pending
            }
        })
        .await
    }

    pub async fn recv_loop(
        &self,
        lp: &Loop,
        mut f: impl FnMut(&Packet<'_>) -> Flow,
    ) -> io::Result<()> {
        let mut buf = vec![0; lp.capacity];
        let mut addr = sys::Addr::new();
        loop {
            let mut n = 0;
            while n < lp.max_ready {
                if lp.stopped() {
                    return Ok(());
                }
                match sys::recv_one(self.fd.raw(), &mut buf, &mut addr) {
                    Ok((len, truncated)) => {
                        self.count(|s| {
                            s.packets += 1;
                            s.syscalls += 1;
                            s.truncated += u64::from(truncated);
                        });
                        n += 1;
                        let p = Packet {
                            data: &buf[..len],
                            addr: &addr,
                            truncated,
                        };
                        if f(&p) == Flow::Stop {
                            return Ok(());
                        }
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                        self.count(|s| s.syscalls += 1);
                        if self.readable(lp.stop.as_ref()).await {
                            return Ok(());
                        }
                        n = 0;
                    }
                    Err(e) => return Err(e),
                }
            }
            self.count(|s| s.yields += 1);
            self.kernel.yield_now().await;
        }
    }

    pub async fn batch_loop(
        &self,
        lp: &Loop,
        batch: &mut Batch,
        mut f: impl FnMut(&Batch) -> Flow,
    ) -> io::Result<()> {
        loop {
            let mut n = 0;
            while n < lp.max_ready {
                if lp.stopped() {
                    return Ok(());
                }
                let r = sys::recv_batch(
                    self.fd.raw(),
                    &mut batch.buf,
                    batch.stride,
                    batch.cap,
                    &mut batch.slots,
                );
                match r {
                    Ok((k, calls)) => {
                        let cut = batch.slots.truncated[..k].iter().filter(|t| **t).count();
                        self.count(|s| {
                            s.packets += k as u64;
                            s.syscalls += calls;
                            s.truncated += cut as u64;
                        });
                        batch.len = k;
                        n += 1;
                        if f(batch) == Flow::Stop {
                            return Ok(());
                        }
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                        self.count(|s| s.syscalls += 1);
                        if self.readable(lp.stop.as_ref()).await {
                            return Ok(());
                        }
                        n = 0;
                    }
                    Err(e) => return Err(e),
                }
            }
            self.count(|s| s.yields += 1);
            self.kernel.yield_now().await;
        }
    }

    pub fn join(&self, group: Ipv4Addr, j: &Join) -> io::Result<()> {
        membership(self.fd.socket(), group, j, true)
    }

    pub fn leave(&self, group: Ipv4Addr, j: &Join) -> io::Result<()> {
        membership(self.fd.socket(), group, j, false)
    }

    pub fn set_mcast_ttl(&self, ttl: u32) -> io::Result<()> {
        self.fd.socket().set_multicast_ttl_v4(ttl)
    }

    pub fn mcast_ttl(&self) -> io::Result<u32> {
        self.fd.socket().multicast_ttl_v4()
    }

    pub fn set_mcast_loop(&self, on: bool) -> io::Result<()> {
        self.fd.socket().set_multicast_loop_v4(on)
    }

    pub fn mcast_loop(&self) -> io::Result<bool> {
        self.fd.socket().multicast_loop_v4()
    }

    pub fn set_mcast_ifname(&self, name: &str) -> io::Result<()> {
        self.fd
            .socket()
            .set_multicast_if_v4(&sys::if_addr_v4(name)?)
    }
}

impl fmt::Debug for Udp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Udp")
            .field("fd", &self.fd)
            .field("stats", &self.stats.get())
            .finish_non_exhaustive()
    }
}
