# Bench and test on Linux arm64; sleep tail on x86_64

- STATUS: OPEN
- PRIORITY: 80

x86_64 EC2 (2026-12-05): make check green, 14 tests. Bench under nice 19 on
the shared box: ping-pong 9.78 us (tokio 9.99), lines 92.9 ns, sleep 500 us
lateness p50 9 us, p99 2436 us, max 24 ms. Rerun the sleep bench at normal
priority to separate CPU contention from the timer path. arm64 not run yet.
