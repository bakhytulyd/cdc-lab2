"""One node: chat with logical clocks (Parts 1-3) a replicated key-value store (Part 4)
and Chandy-Lamport snapshots (Part 6)."""
import http.client
import json
import os
import queue
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]                 # e.g. "node-a"
PEERS = os.environ["PEERS"].split(",")          # e.g. ["node-b:8000", "node-c:8000"]
PEER_ADDR = {p.split(":")[0]: p for p in PEERS}  # "node-b" -> "node-b:8000"
NODES = [NODE_ID, *PEER_ADDR]

lock = threading.RLock()                        # protects all the state below

lamport = 0
vc = {n: 0 for n in NODES}
log = []                                        # chat messages we have shown
delivered = {n: 0 for n in NODES}               # how many messages from each node are in the log
waiting = []                                    # messages that arrived before something they depend on

store = {}                                      # key -> list of concurrent versions {"value", "vc"}
writes = {}                                     # key -> highest own counter used for this key

balance = 1000
snapshots = {}                                  # id -> what this node recorded

outbox = {p: queue.Queue() for p in PEER_ADDR}  # one FIFO channel to every peer
next_seq = {p: 0 for p in PEER_ADDR}            # last number given to a packet for that peer
last_seq = {p: 0 for p in PEER_ADDR}            # last number accepted from that peer


# ---------- network: every packet arrives exactly once, in the order it was sent ----------

def send(peer, kind, data):
    """Queue a packet. Call with the lock held, so numbers and queue order agree."""
    next_seq[peer] += 1
    outbox[peer].put({"from": NODE_ID, "seq": next_seq[peer], "kind": kind, "data": data})


def broadcast(kind, data):
    for peer in PEER_ADDR:
        send(peer, kind, data)


def post(address, packet):
    host, port = address.rsplit(":", 1)
    conn = http.client.HTTPConnection(host, int(port), timeout=1)
    try:
        conn.request("POST", "/internal", json.dumps(packet), {"Content-Type": "application/json"})
        return conn.getresponse().status == 200
    finally:
        conn.close()


def sender(peer):
    """Retry the oldest packet until the peer confirms it, only then take the next one."""
    while True:
        packet = outbox[peer].get()
        while True:
            try:
                if post(PEER_ADDR[peer], packet):
                    break
            except (OSError, http.client.HTTPException):
                pass
            time.sleep(0.2)


def receive(packet):
    peer = packet["from"]
    with lock:
        if packet["seq"] <= last_seq[peer]:
            return                              # a retry of something we already have
        last_seq[peer] = packet["seq"]
        HANDLERS[packet["kind"]](peer, packet["data"])


# ---------- chat ----------

def say(text):
    global lamport
    with lock:
        lamport += 1
        vc[NODE_ID] += 1
        message = {"text": text, "from": NODE_ID, "lamport": lamport, "vc": dict(vc), "seen": dict(delivered)}
        log.append(message)
        delivered[NODE_ID] += 1
        broadcast("chat", message)


def ready(message):
    return all(delivered[n] >= count for n, count in message["seen"].items())


def deliver(message):
    global lamport
    lamport = max(lamport, message["lamport"]) + 1
    for n, count in message["vc"].items():
        vc[n] = max(vc[n], count)
    vc[NODE_ID] += 1
    log.append(message)
    delivered[message["from"]] += 1


def on_chat(peer, message):
    waiting.append(message)
    while True:                                 # one delivery may unblock others
        message = next((m for m in waiting if ready(m)), None)
        if message is None:
            return
        waiting.remove(message)
        deliver(message)


# ---------- replicated store ----------

def covers(x, y):
    """True if clock x is equal to or after clock y."""
    return all(x.get(n, 0) >= count for n, count in y.items())


def add_version(key, new):
    versions = store.get(key, [])
    if any(covers(v["vc"], new["vc"]) for v in versions):
        return                                  # we already have this one or a newer one
    store[key] = [v for v in versions if not covers(new["vc"], v["vc"])] + [new]


def put(key, value, context):
    with lock:
        writes[key] = max(writes.get(key, 0), context.get(NODE_ID, 0)) + 1
        version = {"value": value, "vc": {**context, NODE_ID: writes[key]}}
        add_version(key, version)
        broadcast("kv", {"key": key, "version": version})


def on_kv(peer, data):
    add_version(data["key"], data["version"])


# ---------- bank and snapshot ----------

def transfer(to, amount):
    global balance
    with lock:
        if to not in PEER_ADDR or type(amount) is not int or not 0 < amount <= balance:
            return False
        balance -= amount
        send(to, "money", amount)
        return True


def on_money(peer, amount):
    global balance
    balance += amount
    for snap in snapshots.values():
        if peer in snap["recording"]:           # sent before the sender's marker: it was in flight
            snap["in_flight"][peer].append(amount)


def record(sid):
    """Record our balance, start recording all incoming channels and send markers."""
    snapshots[sid] = {"balance": balance, "in_flight": {p: [] for p in PEER_ADDR}, "recording": set(PEER_ADDR)}
    broadcast("marker", sid)


def on_marker(peer, sid):
    if sid not in snapshots:
        record(sid)
    snapshots[sid]["recording"].discard(peer)   # this channel is complete


def snapshot_state(sid):
    with lock:
        snap = snapshots.get(sid)
        if snap is None:
            return None
        return {"done": not snap["recording"], "balance": snap["balance"],
                "in_flight": {p: list(x) for p, x in snap["in_flight"].items()}}


HANDLERS = {"chat": on_chat, "kv": on_kv, "money": on_money, "marker": on_marker}


# ---------- HTTP ----------

class Handler(BaseHTTPRequestHandler):
    timeout = 5                                 # do not keep threads stuck on a cut connection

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
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})
        if self.path == "/log":
            with lock:
                return_value = {"messages": list(log)}
            return self.reply(200, return_value)
        if self.path.startswith("/kv/"):
            with lock:
                versions = list(store.get(self.path[4:], []))
            return self.reply(200, {"versions": versions})
        if self.path == "/balance":
            with lock:
                amount = balance
            return self.reply(200, {"balance": amount})
        if self.path.startswith("/snapshot/"):
            state = snapshot_state(self.path[len("/snapshot/"):])
            if state is None:
                return self.reply(404, {"error": "unknown snapshot"})
            return self.reply(200, state)
        self.reply(404, {"error": "not found"})

    def do_POST(self):
        if self.path == "/say":
            say(self.body()["text"])
            return self.reply(200, {"ok": True})
        if self.path == "/transfer":
            request = self.body()
            if not transfer(request["to"], request["amount"]):
                return self.reply(400, {"error": "bad transfer"})
            return self.reply(200, {"ok": True})
        if self.path == "/snapshot":
            sid = uuid.uuid4().hex
            with lock:
                record(sid)
            return self.reply(200, {"id": sid})
        if self.path == "/internal":
            receive(self.body())
            return self.reply(200, {"ok": True})
        self.reply(404, {"error": "not found"})

    def do_PUT(self):
        if self.path.startswith("/kv/"):
            request = self.body()
            put(self.path[4:], request["value"], request.get("context", {}))
            return self.reply(200, {"ok": True})
        self.reply(404, {"error": "not found"})

    def log_message(self, *args):
        pass


class Server(ThreadingHTTPServer):
    request_queue_size = 128


for peer in PEER_ADDR:
    threading.Thread(target=sender, args=(peer,), daemon=True).start()
Server(("0.0.0.0", 8000), Handler).serve_forever()
