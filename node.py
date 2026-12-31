"""One node: chat (Lamport + vector clocks, causal order), replicated store, bank with snapshots.

All state is guarded by one lock. Nodes talk through one outgoing queue per peer: a background thread
sends the queue in order and retries until the peer confirms. Every item has a sequence number, so the
receiver can ignore duplicates. Together this makes every link reliable, exactly-once and FIFO.
"""
import http.client
import json
import os
import threading
import time
import uuid
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from itertools import islice
from urllib.parse import unquote

NODE_ID = os.environ["NODE_ID"]                                   # e.g. "node-a"
PEERS = {p.split(":")[0]: p for p in os.environ["PEERS"].split(",")}  # {"node-b": "node-b:8000", ...}
SEND_TIMEOUT = 1        # a cut connection hangs, so give up after this many seconds
RETRY_DELAY = 0.2
BATCH = 100             # at most this many queued items per request

lock = threading.Lock()


# ---------- Links between nodes ----------

class Link:
    """Outgoing FIFO queue to one peer."""

    def __init__(self, address):
        self.address = address
        self.queue = deque()
        self.next_seq = 1
        self.not_empty = threading.Condition(lock)

    def put(self, item):
        """Call with the lock held."""
        self.queue.append({"seq": self.next_seq, **item})
        self.next_seq += 1
        self.not_empty.notify()

    def run(self):
        while True:
            with lock:
                while not self.queue:
                    self.not_empty.wait()
                batch = list(islice(self.queue, BATCH))
            if self.send(batch):
                with lock:                      # only now is it safe to forget them
                    for _ in batch:
                        self.queue.popleft()
            else:
                time.sleep(RETRY_DELAY)

    def send(self, batch):
        connection = http.client.HTTPConnection(self.address, timeout=SEND_TIMEOUT)
        try:
            body = json.dumps({"from": NODE_ID, "items": batch})
            connection.request("POST", "/internal", body, {"Content-Type": "application/json"})
            return connection.getresponse().status == 200
        except (OSError, http.client.HTTPException):
            return False
        finally:
            connection.close()


links = {name: Link(address) for name, address in PEERS.items()}
last_seq = {name: 0 for name in PEERS}          # last item processed from each peer


def broadcast(item):
    for link in links.values():
        link.put(item)


def receive(sender, items):
    """Process a batch from a peer. After a timeout the same items can come again: skip those."""
    for item in items:
        if item["seq"] != last_seq[sender] + 1:
            continue
        last_seq[sender] += 1
        if item["type"] == "chat":
            waiting.append(item["message"])
            show_ready()
        elif item["type"] == "kv":
            store_version(item["key"], item["version"])
        elif item["type"] == "transfer":
            receive_money(sender, item["amount"])
        elif item["type"] == "marker":
            receive_marker(sender, item["id"])


# ---------- Parts 1-3: chat ----------

lamport = 0
vector = {}             # node -> number of its events that we know about
log = []                # messages that we show
shown = {}              # node -> how many of its messages are in the log
waiting = []            # messages that arrived before something they depend on


def show(message):
    log.append(message)
    shown[message["from"]] = shown.get(message["from"], 0) + 1


def say(text):
    global lamport
    lamport += 1
    vector[NODE_ID] = vector.get(NODE_ID, 0) + 1
    message = {"text": text, "from": NODE_ID, "lamport": lamport, "vc": dict(vector), "seen": dict(shown)}
    show(message)
    broadcast({"type": "chat", "message": message})


def show_ready():
    """Show every waiting message whose dependencies are in the log. Each one can unblock others."""
    global lamport
    progress = True
    while progress:
        progress = False
        for message in waiting:
            if all(shown.get(node, 0) >= count for node, count in message["seen"].items()):
                waiting.remove(message)
                lamport = max(lamport, message["lamport"]) + 1
                for node, count in message["vc"].items():
                    vector[node] = max(vector.get(node, 0), count)
                vector[NODE_ID] = vector.get(NODE_ID, 0) + 1
                show(message)
                progress = True
                break                           # the list changed: start again


# ---------- Part 4: replicated store ----------

store = {}              # key -> versions that no other version replaces
used = {}               # key -> highest counter this node has given to a write


def covers(x, y):
    """Clock x is equal to y or after it."""
    return all(x.get(node, 0) >= count for node, count in y.items())


def store_version(key, new):
    versions = store.setdefault(key, [])
    if any(covers(old["vc"], new["vc"]) for old in versions):
        return                                  # late: we already have this version or a newer one
    store[key] = [old for old in versions if not covers(new["vc"], old["vc"])] + [new]


def write(key, value, context):
    used[key] = max(used.get(key, 0), context.get(NODE_ID, 0)) + 1
    version = {"value": value, "vc": {**context, NODE_ID: used[key]}}
    store_version(key, version)
    broadcast({"type": "kv", "key": key, "version": version})


# ---------- Part 6: bank and Chandy-Lamport snapshot ----------

balance = 1000
snapshots = {}          # id -> {"balance", "in_flight": {peer: [amounts]}, "open": peers without a marker yet}


def transfer(to, amount):
    global balance
    balance -= amount
    links[to].put({"type": "transfer", "amount": amount})


def receive_money(sender, amount):
    global balance
    balance += amount
    for snapshot in snapshots.values():
        if sender in snapshot["open"]:          # sent before the peer's snapshot, received after ours
            snapshot["in_flight"][sender].append(amount)


def record(sid):
    """Record our own state and send a marker on every link, in one step (we hold the lock)."""
    snapshots[sid] = {"balance": balance, "in_flight": {p: [] for p in PEERS}, "open": set(PEERS)}
    broadcast({"type": "marker", "id": sid})


def receive_marker(sender, sid):
    if sid not in snapshots:
        record(sid)
    snapshots[sid]["open"].discard(sender)      # everything after the marker is not part of the snapshot


# ---------- HTTP ----------

class Handler(BaseHTTPRequestHandler):
    timeout = 5                                 # do not keep threads for connections that were cut

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def handle_request(self, route):
        """Read the body, run the route with the lock held, answer after the lock is free."""
        try:
            body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")
            with lock:
                status, answer = route(self.path, body)
                data = json.loads(json.dumps(answer))   # copy: the state may change after the lock
        except (ValueError, KeyError, TypeError, AttributeError) as e:
            status, data = 400, {"error": f"bad request: {e!r}"}
        self.reply(status, data)

    def do_GET(self):
        self.handle_request(get)

    def do_POST(self):
        self.handle_request(post)

    def do_PUT(self):
        self.handle_request(put)

    def log_message(self, *args):
        pass


NOT_FOUND = 404, {"error": "not found"}


def get(path, body):
    if path == "/health":
        return 200, {"node": NODE_ID}
    if path == "/log":
        return 200, {"messages": [{k: m[k] for k in ("text", "from", "lamport", "vc")} for m in log]}
    if path.startswith("/kv/"):
        return 200, {"versions": store.get(unquote(path[len("/kv/"):]), [])}
    if path == "/balance":
        return 200, {"balance": balance}
    if path.startswith("/snapshot/"):
        snapshot = snapshots.get(path[len("/snapshot/"):])
        if snapshot:
            return 200, {"done": not snapshot["open"], "balance": snapshot["balance"],
                         "in_flight": snapshot["in_flight"]}
    return NOT_FOUND


def post(path, body):
    if path == "/internal":
        receive(body["from"], body["items"])
        return 200, {}
    if path == "/say":
        say(body["text"])
        return 200, {"ok": True}
    if path == "/transfer":
        to, amount = body["to"], body["amount"]
        if to not in PEERS or type(amount) is not int or amount <= 0:
            return 400, {"error": "need another node and a positive whole amount"}
        if amount > balance:
            return 409, {"error": "not enough money"}
        transfer(to, amount)
        return 200, {"ok": True}
    if path == "/snapshot":
        sid = uuid.uuid4().hex
        record(sid)
        return 200, {"id": sid}
    return NOT_FOUND


def put(path, body):
    if path.startswith("/kv/"):
        write(unquote(path[len("/kv/"):]), body["value"], body.get("context") or {})
        return 200, {"ok": True}
    return NOT_FOUND


if __name__ == "__main__":
    for link in links.values():
        threading.Thread(target=link.run, daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
