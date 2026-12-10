# A timer that wakes early is not armed again

- STATUS: OPEN
- PRIORITY: 80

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

Not measured on Linux, where the timer is a timerfd on CLOCK_REALTIME.

Two ways to fix, to be designed: forget the armed time when the timer event
arrives, so the next turn arms again; or bound the wait by the time left to
the next alarm.
