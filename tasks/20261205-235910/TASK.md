# Busy turns poll the kernel every turn

- STATUS: OPEN
- PRIORITY: 70

A turn with ready jobs still calls kevent / epoll_wait with a zero timeout.
macOS 27.0.1: kevent(0) 11.9 us, select(0) 0.3 us, so yield_now costs 11.9 us
and recv_loop at max_ready 12 spends 1.1 us/packet there. Linux epoll_wait(0)
0.8 us. Poll every N busy turns, or when idle; keep the starvation bound.
