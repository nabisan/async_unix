#![allow(unsafe_code)]

#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "linux")]
pub(crate) use linux::{Poll, drain, wake};

#[cfg(target_os = "macos")]
mod macos;
#[cfg(target_os = "macos")]
pub(crate) use macos::{Poll, drain, wake};

fn check(rc: libc::c_int) -> std::io::Result<libc::c_int> {
    if rc < 0 {
        Err(std::io::Error::last_os_error())
    } else {
        Ok(rc)
    }
}

fn owned(rc: libc::c_int) -> std::io::Result<std::os::fd::OwnedFd> {
    use std::os::fd::FromRawFd;
    // SAFETY: a non-negative return is a new descriptor owned by nobody else.
    check(rc).map(|fd| unsafe { std::os::fd::OwnedFd::from_raw_fd(fd) })
}

fn timespec(ns: i64) -> libc::timespec {
    libc::timespec {
        tv_sec: ns.div_euclid(1_000_000_000),
        tv_nsec: ns.rem_euclid(1_000_000_000),
    }
}

#[cfg(target_os = "linux")]
pub(crate) use linux::recv_batch;
#[cfg(target_os = "macos")]
pub(crate) use macos::recv_batch;

use std::ffi::CStr;
use std::io;
use std::mem;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};
use std::os::fd::RawFd;
use std::ptr;

pub(crate) struct Addr {
    storage: libc::sockaddr_storage,
    len: libc::socklen_t,
}

fn storage_len() -> libc::socklen_t {
    libc::socklen_t::try_from(mem::size_of::<libc::sockaddr_storage>()).expect("fits socklen_t")
}

impl Addr {
    pub(crate) fn new() -> Addr {
        Addr {
            // SAFETY: a C struct of integers; all zeros is a valid value.
            storage: unsafe { mem::zeroed() },
            len: 0,
        }
    }

    pub(crate) fn get(&self) -> Option<SocketAddr> {
        let len = usize::try_from(self.len).expect("socklen_t fits usize");
        match libc::c_int::from(self.storage.ss_family) {
            libc::AF_INET if len >= mem::size_of::<libc::sockaddr_in>() => {
                // SAFETY: the kernel wrote a sockaddr_in; storage is larger and as aligned.
                let a = unsafe { &*(&raw const self.storage).cast::<libc::sockaddr_in>() };
                Some(SocketAddr::V4(SocketAddrV4::new(
                    Ipv4Addr::from(u32::from_be(a.sin_addr.s_addr)),
                    u16::from_be(a.sin_port),
                )))
            }
            libc::AF_INET6 if len >= mem::size_of::<libc::sockaddr_in6>() => {
                // SAFETY: as above, for sockaddr_in6.
                let a = unsafe { &*(&raw const self.storage).cast::<libc::sockaddr_in6>() };
                Some(SocketAddr::V6(SocketAddrV6::new(
                    Ipv6Addr::from(a.sin6_addr.s6_addr),
                    u16::from_be(a.sin6_port),
                    a.sin6_flowinfo,
                    a.sin6_scope_id,
                )))
            }
            _ => None,
        }
    }
}

pub(crate) struct Slots {
    pub(crate) addrs: Vec<Addr>,
    pub(crate) lens: Vec<usize>,
    pub(crate) truncated: Vec<bool>,
    #[cfg(target_os = "macos")]
    pending: Option<io::Error>,
    #[cfg(target_os = "linux")]
    hdrs: Vec<libc::mmsghdr>,
    #[cfg(target_os = "linux")]
    iovs: Vec<libc::iovec>,
}

impl Slots {
    pub(crate) fn new(count: usize) -> Slots {
        Slots {
            addrs: (0..count).map(|_| Addr::new()).collect(),
            lens: vec![0; count],
            truncated: vec![false; count],
            #[cfg(target_os = "macos")]
            pending: None,
            #[cfg(target_os = "linux")]
            // SAFETY: C structs of integers and pointers; zero is valid, set before use.
            hdrs: (0..count).map(|_| unsafe { mem::zeroed() }).collect(),
            #[cfg(target_os = "linux")]
            iovs: (0..count)
                .map(|_| libc::iovec {
                    iov_base: ptr::null_mut(),
                    iov_len: 0,
                })
                .collect(),
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.lens.len()
    }
}

pub(crate) fn recv_one(fd: RawFd, buf: &mut [u8], addr: &mut Addr) -> io::Result<(usize, bool)> {
    let mut iov = libc::iovec {
        iov_base: buf.as_mut_ptr().cast(),
        iov_len: buf.len(),
    };
    // SAFETY: a C struct of integers and pointers; all zeros is a valid value.
    let mut msg: libc::msghdr = unsafe { mem::zeroed() };
    msg.msg_name = (&raw mut addr.storage).cast();
    msg.msg_iov = &raw mut iov;
    msg.msg_iovlen = 1;
    loop {
        msg.msg_namelen = storage_len();
        // SAFETY: msg points at iov, buf and addr, all live and writable for the call.
        let n = unsafe { libc::recvmsg(fd, &raw mut msg, 0) };
        if n >= 0 {
            addr.len = msg.msg_namelen;
            return Ok((n.cast_unsigned(), msg.msg_flags & libc::MSG_TRUNC != 0));
        }
        let e = io::Error::last_os_error();
        if e.kind() != io::ErrorKind::Interrupted {
            return Err(e);
        }
    }
}

pub(crate) fn if_addr_v4(name: &str) -> io::Result<Ipv4Addr> {
    let mut head: *mut libc::ifaddrs = ptr::null_mut();
    // SAFETY: head receives a list we free below.
    check(unsafe { libc::getifaddrs(&raw mut head) })?;
    let (mut seen, mut found) = (false, None);
    let mut p = head;
    while !p.is_null() {
        // SAFETY: p is a node of the list getifaddrs returned, freed only below.
        let ifa = unsafe { &*p };
        // SAFETY: ifa_name is a NUL-terminated string owned by the list.
        if unsafe { CStr::from_ptr(ifa.ifa_name) }.to_bytes() == name.as_bytes() {
            seen = true;
            if !ifa.ifa_addr.is_null() {
                // SAFETY: a non-null ifa_addr points at a sockaddr owned by the list.
                let family = libc::c_int::from(unsafe { (*ifa.ifa_addr).sa_family });
                if family == libc::AF_INET {
                    // SAFETY: an AF_INET address is a sockaddr_in.
                    let a = unsafe { &*ifa.ifa_addr.cast::<libc::sockaddr_in>() };
                    found = Some(Ipv4Addr::from(u32::from_be(a.sin_addr.s_addr)));
                    break;
                }
            }
        }
        p = ifa.ifa_next;
    }
    // SAFETY: head came from getifaddrs and nothing borrows it any more.
    unsafe { libc::freeifaddrs(head) };
    match (found, seen) {
        (Some(a), _) => Ok(a),
        (None, true) => Err(io::Error::new(
            io::ErrorKind::AddrNotAvailable,
            format!("interface {name} has no IPv4 address"),
        )),
        (None, false) => Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!("no interface {name}"),
        )),
    }
}
