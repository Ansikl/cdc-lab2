"""Lab 2 node: chat with Lamport and vector clocks, causal delivery, a replicated key-value store
with vector-clock versions, and a Chandy-Lamport snapshot of bank balances.

Nodes talk to each other over HTTP (POST /internal/deliver). Every pair of nodes has one reliable
FIFO channel per direction:
  - every outgoing message gets a sequence number and waits in a queue for its peer;
  - one sender thread per peer posts the head of the queue (in order) and retries until the peer
    acknowledges it, with a 1 s timeout so a cut-off peer never blocks anything else;
  - the receiver applies a message only if its number is the next one it expects, and ignores repeats.
So every message arrives exactly once and in the order it was sent. Chandy-Lamport needs FIFO
channels, and the chat needs exactly-once delivery, so both rely on this.
"""
import json
import os
import threading
import time
import uuid
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote

NODE_ID = os.environ["NODE_ID"]                                   # e.g. "node-a"
PEERS = [p for p in os.environ["PEERS"].split(",") if p]          # e.g. ["node-b:8000", "node-c:8000"]
PEER_NAMES = [p.split(":")[0] for p in PEERS]                     # ["node-b", "node-c"]
BIND = os.environ.get("BIND", "0.0.0.0")                          # only for local testing
SOURCE = None if BIND == "0.0.0.0" else (BIND, 0)                 # local testing: send from own address
TIMEOUT = 1.0                                                     # peer request timeout, seconds
BATCH = 200                                                       # max messages per peer request

lock = threading.RLock()                                          # guards all state below


# ------------------------------------------------------------------ reliable FIFO channels

class Channel:
    """Outgoing queue to one peer. Messages leave in order and are retried until acknowledged."""

    def __init__(self, address):
        self.host, port = address.split(":")
        self.port = int(port)
        self.queue = []                       # [(seq, message)], not yet acknowledged
        self.next_seq = 1
        self.cond = threading.Condition(lock)
        threading.Thread(target=self.run, daemon=True).start()

    def send(self, message):                  # call while holding `lock`
        self.queue.append((self.next_seq, message))
        self.next_seq += 1
        self.cond.notify()

    def run(self):
        while True:
            with self.cond:
                while not self.queue:
                    self.cond.wait()
                batch = self.queue[:BATCH]
            body = json.dumps({"from": NODE_ID, "messages": [{"seq": s, **m} for s, m in batch]})
            try:
                conn = http.client.HTTPConnection(self.host, self.port, timeout=TIMEOUT,
                                                  source_address=SOURCE)
                conn.request("POST", "/internal/deliver", body, {"Content-Type": "application/json"})
                answer = conn.getresponse()
                acked = json.loads(answer.read())["ack"] if answer.status == 200 else 0
                conn.close()
            except (OSError, ValueError, http.client.HTTPException):
                time.sleep(0.2)               # peer down or cut off: try the same messages again
                continue
            with self.cond:
                self.queue = [(s, m) for s, m in self.queue if s > acked]


channels = {name: Channel(addr) for name, addr in zip(PEER_NAMES, PEERS)}
received_seq = {name: 0 for name in PEER_NAMES}   # last sequence number applied from each peer


def broadcast(message):                       # call while holding `lock`
    for ch in channels.values():
        ch.send(message)


def deliver(sender, messages):
    """Apply messages from one peer in order; ignore repeats. Returns the last applied number."""
    with lock:
        for m in messages:
            if m["seq"] <= received_seq[sender]:
                continue                      # duplicate after a lost acknowledgement
            if m["seq"] != received_seq[sender] + 1:
                break                         # a gap: never happens with one sender thread, but be safe
            received_seq[sender] = m["seq"]
            HANDLERS[m["type"]](sender, m)
        return received_seq[sender]


# ------------------------------------------------------------------ Parts 1-3: chat

lamport = 0
vc = {}                                       # vector clock of this node (chat events only)
log = []                                      # delivered messages, in delivery order
count = {}                                    # how many messages from each node are in `log`
pending = []                                  # messages that arrived too early (Part 3)


def tick_send():
    global lamport
    lamport += 1
    vc[NODE_ID] = vc.get(NODE_ID, 0) + 1


def tick_receive(m):
    global lamport
    lamport = max(lamport, m["lamport"]) + 1
    for node, c in m["vc"].items():
        vc[node] = max(vc.get(node, 0), c)
    vc[NODE_ID] = vc.get(NODE_ID, 0) + 1


def show(m):
    log.append({"text": m["text"], "from": m["from"], "lamport": m["lamport"], "vc": m["vc"]})
    count[m["from"]] = count.get(m["from"], 0) + 1


def say(text):
    with lock:
        tick_send()
        m = {"type": "chat", "text": text, "from": NODE_ID, "lamport": lamport, "vc": dict(vc),
             "seen": dict(count)}             # what the sender had in its log before this message
        show(m)
        broadcast(m)


def ready(m):
    return all(count.get(node, 0) >= n for node, n in m["seen"].items())


def on_chat(sender, m):
    pending.append(m)
    progress = True
    while progress:                           # showing one message can free others
        progress = False
        for p in list(pending):
            if ready(p):
                pending.remove(p)
                tick_receive(p)               # received = shown, not when it arrived
                show(p)
                progress = True


# ------------------------------------------------------------------ Part 4: replicated store

store = {}                                    # key -> [{"value": ..., "vc": {...}}]
own_counter = {}                              # key -> highest counter this node used for the key


def before(x, y):
    """True if clock x happened before clock y."""
    keys = x.keys() | y.keys()
    return all(x.get(k, 0) <= y.get(k, 0) for k in keys) and x != y and \
        any(x.get(k, 0) < y.get(k, 0) for k in keys)


def same(x, y):
    keys = x.keys() | y.keys()
    return all(x.get(k, 0) == y.get(k, 0) for k in keys)


def add_version(key, value, clock):
    """Keep a version unless another one is after it; drop versions that are before it."""
    versions = store.setdefault(key, [])
    if any(same(v["vc"], clock) or before(clock, v["vc"]) for v in versions):
        return                                # we already have it, or something newer
    store[key] = [v for v in versions if not before(v["vc"], clock)] + [{"value": value, "vc": clock}]
    own_counter[key] = max(own_counter.get(key, 0), clock.get(NODE_ID, 0))


def put(key, value, context):
    with lock:
        clock = {k: int(v) for k, v in (context or {}).items() if int(v) > 0}
        counter = max(clock.get(NODE_ID, 0), own_counter.get(key, 0)) + 1   # never reuse a counter
        clock[NODE_ID] = counter
        own_counter[key] = counter
        add_version(key, value, clock)
        broadcast({"type": "kv", "key": key, "value": value, "vc": clock})
        return clock


def on_kv(sender, m):
    add_version(m["key"], m["value"], m["vc"])


# ------------------------------------------------------------------ Part 6: Chandy-Lamport snapshot

balance = 1000
snapshots = {}       # id -> {"balance", "in_flight": {peer: [...]}, "open": set of peers still recorded}


def transfer(to, amount):
    global balance
    with lock:
        balance -= amount                     # the money leaves at once
        channels[to].send({"type": "money", "amount": amount})


def on_money(sender, m):
    global balance
    balance += m["amount"]
    for s in snapshots.values():              # money that was on the wire while we recorded
        if sender in s["open"]:
            s["in_flight"][sender].append(m["amount"])


def record(sid):                              # call while holding `lock`
    snapshots[sid] = {"balance": balance, "in_flight": {p: [] for p in PEER_NAMES},
                      "open": set(PEER_NAMES)}
    broadcast({"type": "marker", "id": sid})  # same FIFO queues as the money: marker after earlier transfers


def start_snapshot():
    sid = uuid.uuid4().hex[:12]
    with lock:
        record(sid)
    return sid


def on_marker(sender, m):
    sid = m["id"]
    if sid not in snapshots:
        record(sid)                           # first marker: record now, the channel from sender is empty
    snapshots[sid]["open"].discard(sender)    # this channel is recorded up to the marker


HANDLERS = {"chat": on_chat, "kv": on_kv, "money": on_money, "marker": on_marker}


# ------------------------------------------------------------------ HTTP API

class Handler(BaseHTTPRequestHandler):
    timeout = 10                              # a half-open connection from a cut peer must not hang a thread

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")

    def do_GET(self):
        path = self.path.split("?")[0]
        if path == "/health":
            return self.reply(200, {"node": NODE_ID})
        if path == "/log":
            with lock:
                return self.reply(200, {"messages": list(log)})
        if path.startswith("/kv/"):
            with lock:
                return self.reply(200, {"versions": list(store.get(unquote(path[4:]), []))})
        if path == "/balance":
            with lock:
                return self.reply(200, {"balance": balance})
        if path.startswith("/snapshot/"):
            with lock:
                s = snapshots.get(path[len("/snapshot/"):])
                if s is None:
                    return self.reply(404, {"error": "unknown snapshot"})
                return self.reply(200, {"done": not s["open"], "balance": s["balance"],
                                        "in_flight": {p: list(a) for p, a in s["in_flight"].items()}})
        self.reply(404, {"error": "not found"})

    def do_POST(self):
        path = self.path.split("?")[0]
        if path == "/internal/deliver":
            b = self.body()
            return self.reply(200, {"ack": deliver(b["from"], b["messages"])})
        if path == "/say":
            say(self.body()["text"])
            return self.reply(200, {"ok": True})
        if path == "/transfer":
            b = self.body()
            if b.get("to") not in channels:
                return self.reply(400, {"error": "unknown node"})
            transfer(b["to"], int(b["amount"]))
            return self.reply(200, {"ok": True})
        if path == "/snapshot":
            return self.reply(200, {"id": start_snapshot()})
        self.reply(404, {"error": "not found"})

    def do_PUT(self):
        path = self.path.split("?")[0]
        if path.startswith("/kv/"):
            b = self.body()
            return self.reply(200, {"vc": put(unquote(path[4:]), b["value"], b.get("context"))})
        self.reply(404, {"error": "not found"})

    def log_message(self, *args):
        pass


class Server(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 64


print(f"{NODE_ID} listening on {BIND}:8000, peers {PEERS}", flush=True)
Server((BIND, 8000), Handler).serve_forever()
