#!/usr/bin/env python3
"""Same-algorithm pure-Python baseline for BloodCache.

Two modes:

  --serve --port P    A small RESP2 server over a Python dict: setsockopt TCP_NODELAY, accept
                      loop, one thread per connection, read -> decode RESP array commands ->
                      dict operations (SET/GET/INCR/RPUSH/ZADD/DEL/PING/QUIT) -> batch replies.
                      This is the "same algorithm, no Blood" baseline for the TCP benchmark.
  --inproc [n]        The same 5-phase in-process loop as `./app bench n` over a Python dict
                      (string / list / hash / zset-in-dict), printing one JSON line.

It is deliberately small: no TTL, no eviction, no AOF, no pub/sub, no HTTP. That is the point:
it measures the language + data-structure cost of the same hot path.
"""
from __future__ import annotations

import argparse
import json
import socket
import socketserver
import sys
import threading
import time


def encode_bulk(b: bytes) -> bytes:
    return b"$%d\r\n%s\r\n" % (len(b), b)


def encode_int(n: int) -> bytes:
    return b":%d\r\n" % n


OK = b"+OK\r\n"
PONG = b"+PONG\r\n"
NIL = b"$-1\r\n"


class Store:
    """dict key -> value; value is bytes (string), list, or dict (zset member -> float)."""

    def __init__(self) -> None:
        self.d: dict = {}

    def execute(self, args: list[bytes]) -> bytes:
        if not args:
            return b"-ERR empty command\r\n"
        cmd = args[0].upper()
        d = self.d
        if cmd == b"PING":
            return PONG
        if cmd == b"GET":
            if len(args) != 2:
                return b"-ERR wrong number of arguments for 'get' command\r\n"
            v = d.get(args[1])
            if v is None:
                return NIL
            if isinstance(v, bytes):
                return encode_bulk(v)
            return b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
        if cmd == b"SET":
            if len(args) < 3:
                return b"-ERR wrong number of arguments for 'set' command\r\n"
            d[args[1]] = args[2]
            return OK
        if cmd == b"INCR":
            if len(args) != 2:
                return b"-ERR wrong number of arguments for 'incr' command\r\n"
            v = d.get(args[1], b"0")
            if not isinstance(v, bytes):
                return b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
            try:
                n = int(v) + 1
            except ValueError:
                return b"-ERR value is not an integer or out of range\r\n"
            d[args[1]] = str(n).encode()
            return encode_int(n)
        if cmd == b"RPUSH":
            if len(args) < 3:
                return b"-ERR wrong number of arguments for 'rpush' command\r\n"
            lst = d.get(args[1])
            if lst is None:
                lst = []
                d[args[1]] = lst
            elif not isinstance(lst, list):
                return b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
            lst.extend(args[2:])
            return encode_int(len(lst))
        if cmd == b"ZADD":
            if len(args) < 4 or (len(args) - 2) % 2:
                return b"-ERR wrong number of arguments for 'zadd' command\r\n"
            z = d.get(args[1])
            if z is None:
                z = {}
                d[args[1]] = z
            elif not isinstance(z, dict):
                return b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
            added = 0
            for i in range(2, len(args), 2):
                try:
                    score = float(args[i])
                except ValueError:
                    return b"-ERR value is not a valid float\r\n"
                m = args[i + 1]
                if m not in z:
                    added += 1
                z[m] = score
            return encode_int(added)
        if cmd == b"DEL":
            n = 0
            for k in args[1:]:
                if d.pop(k, None) is not None:
                    n += 1
            return encode_int(n)
        if cmd == b"DBSIZE":
            return encode_int(len(d))
        if cmd == b"QUIT":
            return OK
        return b"-ERR unknown command '%s'\r\n" % args[0]


class Handler(socketserver.BaseRequestHandler):
    def handle(self) -> None:
        sock = self.request
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        store: Store = self.server.store  # type: ignore[attr-defined]
        buf = b""
        while True:
            try:
                chunk = sock.recv(65536)
            except OSError:
                return
            if not chunk:
                return
            buf += chunk
            out = bytearray()
            pos = 0
            n = len(buf)
            # parse as many complete multibulk commands as are buffered
            while pos < n:
                if buf[pos] != 42:  # '*'
                    nl = buf.find(b"\n", pos)
                    if nl < 0:
                        break
                    line = buf[pos:nl].strip()
                    pos = nl + 1
                    if line:
                        args = line.split()
                        out += store.execute(args)
                        if args[0].upper() == b"QUIT":
                            sock.sendall(bytes(out))
                            return
                    continue
                nl = buf.find(b"\r\n", pos)
                if nl < 0:
                    break
                try:
                    cnt = int(buf[pos + 1 : nl])
                except ValueError:
                    out += b"-ERR Protocol error: invalid multibulk length\r\n"
                    pos = nl + 2
                    continue
                p = nl + 2
                args = []
                complete = True
                for _ in range(cnt):
                    if p >= n:
                        complete = False
                        break
                    if buf[p] != 36:
                        out += b"-ERR Protocol error: expected '$'\r\n"
                        complete = False
                        pos = n
                        break
                    bl = buf.find(b"\r\n", p)
                    if bl < 0:
                        complete = False
                        break
                    ln = int(buf[p + 1 : bl])
                    s = bl + 2
                    if s + ln + 2 > n:
                        complete = False
                        break
                    args.append(buf[s : s + ln])
                    p = s + ln + 2
                if not complete:
                    break
                pos = p
                out += store.execute(args)
                if args and args[0].upper() == b"QUIT":
                    sock.sendall(bytes(out))
                    return
            if out:
                sock.sendall(bytes(out))
            if pos:
                buf = buf[pos:]


class Server(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True
    request_queue_size = 128

    def __init__(self, addr):
        super().__init__(addr, Handler)
        self.store = Store()


def serve(port: int) -> int:
    srv = Server(("127.0.0.1", port))
    sys.stderr.write(f"baseline: resp://127.0.0.1:{port}\n")
    srv.serve_forever()
    return 0


def inproc(n: int) -> int:
    phase = n // 5
    d: dict = {}
    t0 = time.perf_counter_ns()
    for i in range(phase):
        args = [b"SET", f"k:{i}".encode(), f"v:{i}".encode()]
        d[args[1]] = args[2]
    t1 = time.perf_counter_ns()
    hits = 0
    for i in range(phase):
        args = [b"GET", f"k:{i}".encode()]
        v = d.get(args[1])
        if isinstance(v, bytes):
            hits += 1
    t2 = time.perf_counter_ns()
    for i in range(phase):
        args = [b"INCR", b"counter"]
        v = d.get(args[1], b"0")
        nv = int(v) + 1
        d[args[1]] = str(nv).encode()
    t3 = time.perf_counter_ns()
    for i in range(phase):
        args = [b"RPUSH", f"l:{i % 1000}".encode(), f"x:{i}".encode()]
        lst = d.get(args[1])
        if lst is None:
            lst = []
            d[args[1]] = lst
        lst.append(args[2])
    t4 = time.perf_counter_ns()
    for i in range(phase):
        args = [b"ZADD", f"z:{i % 1000}".encode(), str(i % 7).encode(), f"m:{i}".encode()]
        z = d.get(args[1])
        if z is None:
            z = {}
            d[args[1]] = z
        z[args[3]] = float(args[2])
    t5 = time.perf_counter_ns()
    total = t5 - t0
    ops = phase * 5
    print(json.dumps({
        "mode": "inprocess", "n": n, "ops": ops, "hits": hits,
        "total_ns": total, "ops_per_s": ops * 1e9 / total if total else 0.0,
        "set_ns": t1 - t0, "get_ns": t2 - t1, "incr_ns": t3 - t2,
        "rpush_ns": t4 - t3, "zadd_ns": t5 - t4, "keys": len(d),
    }))
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--serve", action="store_true")
    ap.add_argument("--inproc", action="store_true")
    ap.add_argument("--port", type=int, default=8120)
    ap.add_argument("n", nargs="?", type=int, default=200_000)
    a = ap.parse_args()
    if a.serve:
        return serve(a.port)
    if a.inproc:
        return inproc(a.n)
    ap.print_help()
    return 2


if __name__ == "__main__":
    sys.exit(main())
