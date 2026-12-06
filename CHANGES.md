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
