# Notes

Team: Bakhytuly Dias, Aidar Damir

**How to run my image:** 
```bash
IMAGE=ghcr.io/bakhytulyd/cdc-lab2:FULL_COMMIT_SHA docker compose up
```

**One design decision and why:** Each node has one FIFO queue per peer and retries a packet until it is confirmed. The receiver ignores repeats using sequence numbers. So everything arrives exactly once and in order, which the snapshot needs.

**One bug I had, how I found it, and a link to the commit that fixed it:** nothing found
