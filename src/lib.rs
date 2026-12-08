#[cfg(not(any(target_os = "linux", target_os = "macos")))]
compile_error!("async_unix supports Linux and macOS");

mod fd;
mod inbox;
mod pool;
mod reader;
mod runtime;
mod sys;
mod tcp;
mod udp;
mod writer;

pub use fd::Stats;
pub use pool::Blocking;
pub use reader::Reader;
pub use runtime::{Config, Handle, Runtime, Turn};
pub use socket2;
pub use tcp::{Listener, connect, listen, stream};
pub use udp::{Batch, Bind, CAPACITY, Flow, Join, Loop, Packet, Udp, UdpStats};
pub use writer::{Stop, Wait, Writer, WriterStats};
