use std::cell::Cell;
use std::fmt;
use std::future::Future;
use std::io;
use std::rc::Rc;

use async_kernel::{Cycle, Priority, Scheduler, Task, TimeSource};
use time_ns::{Clock, Span, Time, WallClock};

use crate::fd::{Io, Stats};
use crate::pool::{Blocking, Pool};

#[derive(Clone, Debug)]
pub struct Config {
    pub kernel: async_kernel::Config,
    pub max_wait: Span,
    pub max_events: usize,
    pub read_buf: usize,
    pub read_max: usize,
    pub write_budget: usize,
    pub threads: usize,
}

impl Default for Config {
    fn default() -> Config {
        Config {
            kernel: async_kernel::Config::default(),
            max_wait: Span::milliseconds(50),
            max_events: 256,
            read_buf: 128 << 10,
            read_max: 100 << 20,
            write_budget: 128 << 10,
            threads: 2,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Turn {
    pub events: usize,
    pub waited: bool,
    pub cycle: Cycle,
}

#[derive(Clone)]
pub struct Handle {
    kernel: async_kernel::Handle,
    pub(crate) io: Rc<Io>,
    pool: Rc<Pool>,
    pub(crate) read_buf: usize,
    pub(crate) read_max: usize,
    pub(crate) write_budget: usize,
}

impl Handle {
    pub fn kernel(&self) -> &async_kernel::Handle {
        &self.kernel
    }

    pub fn spawn<T: 'static>(&self, f: impl Future<Output = T> + 'static) -> Task<T> {
        self.kernel.spawn(f)
    }

    pub fn spawn_with<T: 'static>(
        &self,
        p: Priority,
        f: impl Future<Output = T> + 'static,
    ) -> Task<T> {
        self.kernel.spawn_with(p, f)
    }

    pub fn time_source(&self) -> TimeSource {
        self.kernel.time_source()
    }

    pub fn now(&self) -> Time {
        self.kernel.time_source().now()
    }

    pub fn blocking<T: Send + 'static>(
        &self,
        f: impl FnOnce() -> T + Send + 'static,
    ) -> Blocking<T> {
        self.pool.submit(f)
    }
}

impl fmt::Debug for Handle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Handle").finish_non_exhaustive()
    }
}

pub struct Runtime<C: Clock = WallClock> {
    scheduler: Scheduler,
    handle: Handle,
    clock: C,
    max_wait: Span,
}

impl Runtime<WallClock> {
    pub fn new(config: &Config) -> io::Result<Runtime<WallClock>> {
        Runtime::with_clock(config, WallClock)
    }
}

impl<C: Clock> Runtime<C> {
    pub fn with_clock(config: &Config, clock: C) -> io::Result<Runtime<C>> {
        let scheduler = Scheduler::new(&config.kernel, clock.now()).map_err(io::Error::other)?;
        let io = Rc::new(Io::new(config.max_events)?);
        let waker = io.waker();
        let pool = Rc::new(Pool::new(config.threads, waker.clone()));
        scheduler.set_wake_hook(move || waker.wake());
        let handle = Handle {
            kernel: scheduler.handle(),
            io,
            pool,
            read_buf: config.read_buf,
            read_max: config.read_max,
            write_budget: config.write_budget,
        };
        Ok(Runtime {
            scheduler,
            handle,
            clock,
            max_wait: config.max_wait,
        })
    }

    pub fn handle(&self) -> Handle {
        self.handle.clone()
    }

    pub fn stats(&self) -> Stats {
        let pool = &self.handle.pool;
        Stats {
            jobs: pool.jobs(),
            in_flight: pool.in_flight(),
            queue_max: pool.queue_max(),
            ..self.handle.io.stats.get()
        }
    }

    pub fn turn(&mut self) -> io::Result<Turn> {
        let io = &self.handle.io;
        io.sync()?;
        let timeout = if !self.scheduler.is_idle() {
            Span::ZERO
        } else if let Some(at) = self.scheduler.next_alarm() {
            io.arm(at)?;
            let left = at.checked_since(self.clock.now()).unwrap_or(self.max_wait);
            self.max_wait.min(left).max(Span::ZERO)
        } else {
            self.max_wait
        };
        let events = io.wait(timeout)?;
        self.handle.pool.complete();
        let cycle = self.scheduler.run_cycle(self.clock.now());
        let mut s = io.stats.get();
        s.turns += 1;
        io.stats.set(s);
        Ok(Turn {
            events,
            waited: timeout > Span::ZERO,
            cycle,
        })
    }

    pub fn block_on<T: 'static>(&mut self, f: impl Future<Output = T> + 'static) -> io::Result<T> {
        let out = Rc::new(Cell::new(None));
        let set = out.clone();
        drop(self.handle.spawn(async move { set.set(Some(f.await)) }));
        loop {
            self.turn()?;
            if let Some(v) = out.take() {
                return Ok(v);
            }
        }
    }
}

impl<C: Clock> Drop for Runtime<C> {
    fn drop(&mut self) {
        self.handle.pool.close();
    }
}

impl<C: Clock> fmt::Debug for Runtime<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Runtime")
            .field("now", &self.scheduler.now())
            .field("tasks", &self.scheduler.num_tasks())
            .field("stats", &self.stats())
            .finish_non_exhaustive()
    }
}
