# A timer that wakes early is not armed again

- STATUS: CLOSED
- PRIORITY: 80
- TAGS: release

Runtime::turn arms the kernel timer for the next alarm and waits up to
max_wait. Io::arm skips the call when the alarm time is the one it armed
last. The kernel timer is one-shot. When it wakes the loop before the
runtime's clock reaches the alarm time, the alarm does not fire, the timer is
not armed again, and the alarm fires one max_wait later.

Measured on macOS, Apple M4, 2026-12-10, with a bare runtime and one sleep,
v0.2.0. The code in turn and arm is the same at 0.3.0.

| sleep | max_wait | late                                  |
|-------+----------+---------------------------------------|
| 2 s   | 50 ms    | 0.05 and 0.07 ms                      |
| 20 s  | 50 ms    | 0.01 to 0.02 ms, four of four         |
| 60 s  | 50 ms    | 0.5 to 1.8 ms, three; 51 ms, seven    |
| 300 s | 50 ms    | 50.8 ms, ten of ten                   |
| 300 s | 200 ms   | 200.8 ms, six of six                  |

Turn by turn, a sleep that fired late: the turn at the timer's wake ended
before the due time with no alarm fired, 0.027 ms before for 60 s and 0.20
to 0.22 ms before for 300 s; the next turn ended 51 ms after it and fired
the alarm. A sleep that fired on time: the turn ended 0.02 ms after the due
time and fired it. The longer the sleep, the earlier the wake.

A plain kqueue timer with NOTE_ABSOLUTE, read against the wall clock: 26 to
89 us after the deadline for 1 to 60 s, apart from two of 3 and 7 ms; for
300 s, one 150 us before and one 129 us after.

Seen first in the roundtrip probe: its 300 s timers fired 36 to 51 ms late.

Linux, gt-algo (m7i-flex.xlarge), nice -n 19, load average about 3, the same
program: 20 s, 0.03 to 0.07 ms late; 60 s, 0.03 to 0.70 ms late; 300 s, 0.03
to 0.50 ms late; four of four each. The timerfd woke the loop after the due
time every time, so the fault was not seen there.

Fix, as on the design page: Runtime::turn waits min(max_wait, time left to
the nearest alarm). The kernel timer and its skip stay as they are.

Stage 1, done: the change and tests/timer.rs. A runtime on a clock 300 ms
behind the wall clock, and one 300 ms ahead, max_wait 2 s, a 500 ms sleep:
before the change neither fired within 100 ms of due, after it both do. The
page said 30 ms, 200 ms and 10 ms; the wider figures keep the test steady on
a loaded machine.

Stage 2, 2026-12-10, the fix at 9dec579.

Bare runtime, one sleep, late by:

| sleep | max_wait | Apple M4, before        | Apple M4, after          | gt-algo, after          |
|-------+----------+-------------------------+--------------------------+-------------------------|
| 2 s   | 50 ms    | 0.05 and 0.07 ms        | 0.03 ms                  | 0.03 ms                 |
| 20 s  | 50 ms    | 0.01 to 0.02 ms         | 0.05 to 0.06 ms, 4 of 4  | 0.02 to 0.98 ms, 4 of 4 |
| 60 s  | 50 ms    | 51 ms, 7 of 10          | 0.05 to 0.14 ms, 6 of 6  | 0.03 to 0.06 ms, 4 of 4 |
| 300 s | 50 ms    | 50.8 ms, 10 of 10       | 0.08 to 0.75 ms, 6 of 6  | 0.02 to 0.07 ms, 4 of 4 |
| 300 s | 200 ms   | 200.8 ms, 6 of 6        | 0.11 to 0.12 ms, 4 of 4  | not run                 |

On the Mac the timer still wakes the loop early, 0.27 to 0.29 ms before due
for 300 s; the bounded wait covers the rest. gt-algo at nice -n 19, load
average about 4.

make bench, before (131a29a) and after, two runs each:

|                                 | M4 before    | M4 after     | gt-algo before | gt-algo after |
|---------------------------------+--------------+--------------+----------------+---------------|
| tcp ping-pong round trip, ns    | 14028, 13688 | 13972, 12602 | 6813, 7562     | 9799, 7378    |
| socketpair line, ns             | 35.7, 39.1   | 37.0, 38.3   | 68.0, 78.4     | 69.9, 58.7    |
| sleep 500 us, lateness p50, us  | 16, 12       | 15, 14       | 12, 12         | 13, 13        |
| sleep 500 us, lateness p99, us  | 56, 258      | 31, 37       | 1006, 1044     | 888, 887      |
| udp recv_loop, ns per packet    | 2135, 1990   | 1988, 2049   | 752, 581       | 551, 589      |
| udp batch_loop, ns per packet   | 839, 861     | 951, 858     | 483, 374       | 385, 364      |

No difference beyond the spread between runs. gt-algo at nice -n 19 with a
load average near 7 on 4 vCPUs.

The roundtrip probe, live on Upstox after the close, 1000 s with the 300 s
period, its timer late instants:

- with async_unix v0.2.0: 50.8, 0.4 and 50.8 ms. Across the day's three runs
  on v0.2.0, seven of nine timers fired 36 to 51 ms late.
- with the fix patched in, in a copy outside the repository: 0.07, 0.45 and
  0.04 ms. Replay prints the same summary.

The probe and the crates under it (async_ssl, async_http, async_websocket,
venue_ws, venue_upstox) built against 0.3.0 with the fix without a change.

Open: the release, and the pin moves in the crates that pin v0.2.0.
