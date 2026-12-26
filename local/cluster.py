"""LOCAL stand-in for the course cluster.py: 3 processes instead of 3 containers, iptables instead of ip neigh.
Same Node/Cluster API and semantics (cut = packets silently dropped). Test files are the original ones."""
import json, os, subprocess, sys, time, urllib.error, urllib.request
from itertools import combinations

NODES = ["node-a", "node-b", "node-c"]
IP = {"node-a": "127.0.0.2", "node-b": "127.0.0.3", "node-c": "127.0.0.4"}
NODE_PY = os.environ["NODE_PY"]                 # set by local/test_local.sh


class Node:
    def __init__(self, name, url):
        self.name, self.url = name, url

    def request(self, method, path, body=None, timeout=5):
        data = None if body is None else json.dumps(body).encode()
        req = urllib.request.Request(self.url + path, data, {"Content-Type": "application/json"}, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.status, json.load(r)
        except urllib.error.HTTPError as e:
            return e.code, None

    def ok(self, method, path, body=None):
        status, answer = self.request(method, path, body)
        assert status == 200, f"{method} {path} on {self.name}: HTTP {status}"
        return answer

    def say(self, text):
        return self.ok("POST", "/say", {"text": text})

    def log(self):
        return [m["text"] for m in self.ok("GET", "/log")["messages"]]

    def get(self, key):
        return self.ok("GET", f"/kv/{key}")["versions"]

    def put(self, key, value, context=None):
        return self.ok("PUT", f"/kv/{key}", {"value": value, "context": context or {}})

    def values(self, key):
        return sorted(v["value"] for v in self.get(key))


def ipt(*args):
    subprocess.run(["iptables", *args], check=False, capture_output=True)


class Cluster:
    def __init__(self, image=None):
        self.is_cut = False
        self.rules = []
        self.procs = []
        for n in NODES:
            peers = ",".join(f"{p}:8000" for p in NODES if p != n)
            env = {**os.environ, "NODE_ID": n, "PEERS": peers, "BIND": IP[n]}
            self.procs.append(subprocess.Popen([sys.executable, NODE_PY], env=env,
                                               stdout=open(f"/tmp/{n}.log", "w"), stderr=subprocess.STDOUT))
        self.nodes = {n: Node(n, f"http://{IP[n]}:8000") for n in NODES}
        wait(self.healthy, "GET /health must answer 200 on all nodes", 20)

    def healthy(self):
        try:
            return all(n.request("GET", "/health", timeout=1)[0] == 200 for n in self.nodes.values())
        except OSError:
            return False

    def cut(self, x, y):
        for s, d in ((IP[x], IP[y]), (IP[y], IP[x])):
            rule = ["OUTPUT", "-s", s, "-d", d, "-j", "DROP"]
            ipt("-A", *rule)
            self.rules.append(rule)
        time.sleep(0.6)                         # like "docker exec ... ip neigh" in the real cluster.py
        self.is_cut = True

    def heal(self):
        for rule in self.rules:
            ipt("-D", *rule)
        self.rules = []
        time.sleep(0.6)                         # like "docker exec ... ip neigh" in the real cluster.py
        self.is_cut = False

    def stop(self):
        self.heal()
        for p in self.procs:
            p.kill()
            p.wait()


def wait(condition, message, seconds=20):
    end = time.monotonic() + seconds
    while not condition():
        assert time.monotonic() < end, f"not true after {seconds} s: {message}"
        time.sleep(0.1)


def pairs():
    return list(combinations(NODES, 2))
