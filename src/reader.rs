use std::fmt;
use std::io;
use std::rc::Rc;

use crate::fd::{Dir, Fd};

pub struct Reader {
    fd: Rc<Fd>,
    buf: Vec<u8>,
    start: usize,
    end: usize,
    scanned: usize,
    pending: usize,
    max: usize,
    eof: bool,
}

fn is_eof(e: &io::Error) -> bool {
    use io::ErrorKind::{
        BrokenPipe, ConnectionReset, HostUnreachable, NetworkDown, NetworkUnreachable, TimedOut,
    };
    matches!(
        e.kind(),
        ConnectionReset
            | BrokenPipe
            | TimedOut
            | HostUnreachable
            | NetworkUnreachable
            | NetworkDown
    ) || e.raw_os_error() == Some(libc::ENETRESET)
}

impl Reader {
    pub(crate) fn new(fd: Rc<Fd>, size: usize, max: usize) -> Reader {
        let size = size.clamp(1, max.max(1));
        Reader {
            fd,
            buf: vec![0; size],
            start: 0,
            end: 0,
            scanned: 0,
            pending: 0,
            max: max.max(size),
            eof: false,
        }
    }

    pub fn data(&self) -> &[u8] {
        &self.buf[self.start..self.end]
    }

    pub fn consume(&mut self, n: usize) {
        assert!(
            n <= self.end - self.start,
            "consume {n} of {} bytes",
            self.end - self.start
        );
        self.start += n;
        if self.start == self.end {
            self.start = 0;
            self.end = 0;
            self.scanned = 0;
        }
    }

    pub fn is_eof(&self) -> bool {
        self.eof && self.start == self.end
    }

    fn settle(&mut self) {
        let n = std::mem::take(&mut self.pending);
        if n > 0 {
            self.consume(n);
        }
    }

    fn reserve(&mut self, need: usize) -> io::Result<()> {
        if self.buf.len() - self.start >= need {
            return Ok(());
        }
        if self.start > 0 {
            self.buf.copy_within(self.start..self.end, 0);
            self.end -= self.start;
            self.scanned = self.scanned.saturating_sub(self.start);
            self.start = 0;
        }
        if self.buf.len() >= need {
            return Ok(());
        }
        if need > self.max {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("{need} bytes exceed the reader maximum {}", self.max),
            ));
        }
        self.buf.resize(need.next_power_of_two().min(self.max), 0);
        Ok(())
    }

    pub async fn fill(&mut self) -> io::Result<usize> {
        self.settle();
        if self.eof {
            return Ok(0);
        }
        self.reserve(self.end - self.start + 1)?;
        loop {
            self.fd.ready(Dir::Read).await;
            match self.fd.read(&mut self.buf[self.end..]) {
                Ok(0) => {
                    self.eof = true;
                    return Ok(0);
                }
                Ok(n) => {
                    self.end += n;
                    return Ok(n);
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                Err(e) if is_eof(&e) => {
                    self.eof = true;
                    return Ok(0);
                }
                Err(e) => return Err(e),
            }
        }
    }

    pub async fn read_until(&mut self, delim: u8) -> io::Result<Option<&[u8]>> {
        self.settle();
        loop {
            let from = self.scanned.max(self.start);
            if let Some(i) = self.buf[from..self.end].iter().position(|&b| b == delim) {
                let at = from + i;
                self.pending = at + 1 - self.start;
                self.scanned = at + 1;
                return Ok(Some(&self.buf[self.start..at]));
            }
            self.scanned = self.end;
            if self.fill().await? == 0 {
                return if self.start == self.end {
                    Ok(None)
                } else {
                    Err(io::ErrorKind::UnexpectedEof.into())
                };
            }
        }
    }

    #[cfg(feature = "bin_prot")]
    pub async fn read_frame(&mut self) -> Result<Option<&[u8]>, bin_prot::frame::FrameError> {
        use bin_prot::frame::{FrameError, HEADER};
        self.settle();
        loop {
            let have = self.end - self.start;
            if have >= HEADER {
                let mut h = [0; HEADER];
                h.copy_from_slice(&self.buf[self.start..self.start + HEADER]);
                let len = u64::from_le_bytes(h);
                let max = self.max.saturating_sub(HEADER);
                let n = usize::try_from(len)
                    .ok()
                    .filter(|&n| n <= max)
                    .ok_or(FrameError::TooLarge { len, max })?;
                if have >= HEADER + n {
                    self.pending = HEADER + n;
                    let at = self.start + HEADER;
                    return Ok(Some(&self.buf[at..at + n]));
                }
                self.reserve(HEADER + n)?;
            }
            if self.fill().await? == 0 {
                return if self.start == self.end {
                    Ok(None)
                } else {
                    Err(io::Error::from(io::ErrorKind::UnexpectedEof).into())
                };
            }
        }
    }
}

impl fmt::Debug for Reader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Reader")
            .field("fd", &self.fd)
            .field("buffered", &(self.end - self.start))
            .field("capacity", &self.buf.len())
            .field("eof", &self.eof)
            .finish_non_exhaustive()
    }
}
