## Unreleased

## Release v0.3.1

- `Runtime::turn` bounds an idle wait by the time left to the nearest alarm.
  A kernel timer that woke the loop just before the alarm was due left the
  alarm to fire one `max_wait` later.

## Release v0.3.0

- `Handle::blocking(f)` runs `f` on a worker thread and resolves on the
  runtime thread. Results come back through an inbox and the existing wake
  descriptor; no cycle runs on a worker. A panic in `f` resumes when the
  `Blocking` future is polled. Jobs start in submission order.
- `Config::threads` (default 2), started on first use. Dropping the
  `Runtime` finishes queued jobs and joins the workers.
- `Stats`: `jobs`, `in_flight`, `queue_max`.

## Release v0.2.0

- UDP: `Udp::bind` (joins when the address is multicast), `bind_any`,
  `send_to` / `send_to_now`, `send` / `send_now`, `recv_loop`, and
  `batch_loop` (recvmmsg on Linux, a recvmsg loop on macOS). Truncated
  datagrams are flagged.
- IPv4 multicast: join and leave by interface name, optionally per source;
  multicast TTL, loopback and interface.

## Release v0.1.0

- Initial release: epoll (Linux) and kqueue (macOS) driver for async_kernel.
  TCP listen and connect, buffered `Reader` and `Writer`.
- Depend on async_kernel v0.3.0 and bin_prot v0.3.0.
