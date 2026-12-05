use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::rc::Rc;

use socket2::{Domain, Protocol, Socket, Type};
use time_ns::Span;

use crate::fd::{Dir, Fd};
use crate::reader::Reader;
use crate::runtime::Handle;
use crate::writer::Writer;

pub fn stream(h: &Handle, sock: Socket) -> io::Result<(Reader, Writer)> {
    let fd = Rc::new(Fd::new(&h.io, sock)?);
    Ok((
        Reader::new(fd.clone(), h.read_buf, h.read_max),
        Writer::new(h, fd, h.write_budget),
    ))
}

pub async fn connect(h: &Handle, addr: SocketAddr, timeout: Span) -> io::Result<(Reader, Writer)> {
    let sock = Socket::new(Domain::for_address(addr), Type::STREAM, Some(Protocol::TCP))?;
    sock.set_tcp_nodelay(true)?;
    let fd = Fd::new(&h.io, sock)?;
    match fd.socket().connect(&addr.into()) {
        Ok(()) => {}
        Err(e) if e.raw_os_error() == Some(libc::EINPROGRESS) => {
            if h.time_source()
                .with_timeout(timeout, fd.ready(Dir::Write))
                .await
                .is_err()
            {
                return Err(io::ErrorKind::TimedOut.into());
            }
            if let Some(e) = fd.socket().take_error()? {
                return Err(e);
            }
        }
        Err(e) => return Err(e),
    }
    let fd = Rc::new(fd);
    Ok((
        Reader::new(fd.clone(), h.read_buf, h.read_max),
        Writer::new(h, fd, h.write_budget),
    ))
}

pub fn listen(h: &Handle, addr: SocketAddr, backlog: i32) -> io::Result<Listener> {
    let sock = Socket::new(Domain::for_address(addr), Type::STREAM, Some(Protocol::TCP))?;
    sock.set_reuse_address(true)?;
    sock.bind(&addr.into())?;
    sock.listen(backlog)?;
    Ok(Listener {
        h: h.clone(),
        fd: Fd::new(&h.io, sock)?,
    })
}

pub struct Listener {
    h: Handle,
    fd: Fd,
}

impl Listener {
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.fd
            .socket()
            .local_addr()?
            .as_socket()
            .ok_or_else(|| io::Error::other("listener has no inet address"))
    }

    pub async fn accept(&mut self) -> io::Result<(Reader, Writer, SocketAddr)> {
        loop {
            match self.fd.socket().accept() {
                Ok((sock, addr)) => {
                    sock.set_tcp_nodelay(true)?;
                    let (r, w) = stream(&self.h, sock)?;
                    let addr = addr
                        .as_socket()
                        .ok_or_else(|| io::Error::other("peer has no inet address"))?;
                    return Ok((r, w, addr));
                }
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::WouldBlock
                            | io::ErrorKind::ConnectionAborted
                            | io::ErrorKind::Interrupted
                    ) =>
                {
                    self.fd.ready(Dir::Read).await;
                }
                Err(e) => return Err(e),
            }
        }
    }
}

impl fmt::Debug for Listener {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Listener")
            .field("fd", &self.fd)
            .finish_non_exhaustive()
    }
}
