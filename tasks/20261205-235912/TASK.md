# Receive timestamps and drop counter

- STATUS: OPEN
- PRIORITY: 40

SO_TIMESTAMPNS on Linux, SO_TIMESTAMP on macOS, per packet in Packet; and
SO_RXQ_OVFL so a feed handler sees kernel drops. Needs cmsg parsing in sys.
