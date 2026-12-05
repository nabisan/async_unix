# Pipes and terminals

- STATUS: OPEN
- PRIORITY: 20

Fd holds a socket2::Socket only. Non-socket descriptors need O_NONBLOCK
via fcntl and read / write instead of send.
