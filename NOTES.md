# Notes

Team: Sadvakassov Ansagan (solo, IT-2408)

**How to run my image:**

Every green commit on `main` publishes `ghcr.io/ansikl/cdc-lab2:<full commit SHA>` (public, no login needed):

```bash
docker pull ghcr.io/ansikl/cdc-lab2:4bb0dfd1ce68dc8b174b087d1ac4bb177d6b6bd3
IMAGE=ghcr.io/ansikl/cdc-lab2:4bb0dfd1ce68dc8b174b087d1ac4bb177d6b6bd3 docker compose up -d
curl -X POST localhost:8001/say -H 'Content-Type: application/json' -d '{"text":"hi"}'
curl localhost:8002/log
IMAGE=ghcr.io/ansikl/cdc-lab2:4bb0dfd1ce68dc8b174b087d1ac4bb177d6b6bd3 ./test.sh   # original tests
```

Without Docker (Linux, root): `sudo bash local/test_local.sh` runs the same test files against three
`node.py` processes on 127.0.0.2-4 and cuts links with iptables.

**One design decision and why:**

All node-to-node traffic goes through one reliable FIFO channel per peer. Each outgoing message gets a
sequence number and waits in that peer's queue; one sender thread per peer posts the queue in order
(`POST /internal/deliver`, 1 s timeout) and retries until the peer acknowledges. The receiver applies only
the next expected number and ignores repeats. So a cut only delays messages: after `heal` they arrive
exactly once and in send order. This one mechanism serves every part: chat messages are never lost or
duplicated (Parts 1-3, 5), store updates converge after a partition (Part 4), and Chandy-Lamport gets the
FIFO channels it requires, because a marker uses the same queue as the transfers sent before it (Part 6).
The 1 s timeout and one thread per peer mean a cut-off peer never blocks requests to the healthy one.

**One bug I had, how I found it, and a link to the commit that fixed it:**

My local runner (no Docker) failed Parts 2 and 3: `node-c must hold the answer back`, yet node-c showed the
answer at once although the a–c link was cut. Printing the peer address in `/internal/deliver` showed that
every request came from 127.0.0.1, not from the node's own 127.0.0.x, so the iptables rules (`-s 127.0.0.2
-d 127.0.0.4 -j DROP`) never matched and the "cut" let everything through. Fix: in local mode the client
binds to the node's own address (`source_address=(BIND, 0)`); in Docker `BIND` is 0.0.0.0 and nothing
changes. Commit: https://github.com/Ansikl/cdc-lab2/commit/4bb0dfd1ce68dc8b174b087d1ac4bb177d6b6bd3
