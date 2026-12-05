# Bench and test on Linux x86_64 and arm64

- STATUS: OPEN
- PRIORITY: 80

epoll + timerfd + eventfd path is only cross-checked with clippy.
Run make check and make bench on EC2. M4 (kqueue): tcp ping-pong 13.9 us
(tokio 14.8), lines 37 ns, sleep 500 us lateness p50 15 us p99 51 us.
