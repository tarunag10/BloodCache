#!/usr/bin/env python3
"""Pipelined RESP load generator: measures req/s and per-batch latency for any RESP server.

One persistent TCP connection; each batch is `--pipeline` (default 64) commands of the same
SET/GET/INCR mix used by `./app bench --live`: cycle k -> SET b:{k} v:{batch}, GET b:{k},
INCR b:counter. Prints one JSON line:

  {"ops":N,"pipeline":P,"batches":B,"total_ns":..,"ops_per_s":..,
   "batch_p50_ns":..,"batch_p99_ns":..,"op_p50_ns":..,"op_p99_ns":..}

Usage: loadgen_resp.py --port 8117 --ops 100000 [--pipeline 64]
"""
from __future__ import annotations

import argparse
import json
import socket
import sys
import time


def enc(args: list[bytes]) -> bytes:
    out = b"*%d\r\n" % len(args)
    for a in args:
        out += b"$%d\r\n%s\r\n" % (len(a), a)
    return out


def pct(sorted_ns: list[int], p: int) -> int:
    if not sorted_ns:
        return 0
    idx = (p * len(sorted_ns) + 99) // 100 - 1
    if idx >= len(sorted_ns):
        idx = len(sorted_ns) - 1
    return sorted_ns[idx]


def count_replies(buf: bytes, want: int) -> tuple[int, int]:
    """Returns (replies_parsed, bytes_consumed) for flat replies (+ - : $)."""
    pos = 0
    seen = 0
    n = len(buf)
    while seen < want and pos < n:
        t = buf[pos]
        if t in (43, 45, 58):
            nl = buf.find(b"\r\n", pos)
            if nl < 0:
                break
            pos = nl + 2
            seen += 1
        elif t == 36:
            nl = buf.find(b"\r\n", pos)
            if nl < 0:
                break
            ln = int(buf[pos + 1 : nl])
            if ln < 0:
                pos = nl + 2
                seen += 1
                continue
            end = nl + 2 + ln + 2
            if end > n:
                break
            pos = end
            seen += 1
        elif t == 42:
            # arrays are not part of the mix; parse shallowly
            nl = buf.find(b"\r\n", pos)
            if nl < 0:
                break
            cnt = int(buf[pos + 1 : nl])
            if cnt <= 0:
                pos = nl + 2
                seen += 1
                continue
            break
        else:
            break
    return seen, pos


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=8117)
    ap.add_argument("--ops", type=int, default=100_000)
    ap.add_argument("--pipeline", type=int, default=64)
    a = ap.parse_args()
    pipe = max(1, a.pipeline)
    batches = max(1, a.ops // pipe)
    s = socket.create_connection(("127.0.0.1", a.port), timeout=30)
    s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    s.settimeout(30)
    # warmup
    s.sendall(enc([b"PING"]))
    buf = s.recv(4096)
    times: list[int] = []
    seen_total = 0
    for b in range(batches):
        parts = []
        for k in range(pipe):
            op = (b * pipe + k) % 3
            if op == 0:
                parts.append(enc([b"SET", b"b:%d" % k, b"v:%d" % b]))
            elif op == 1:
                parts.append(enc([b"GET", b"b:%d" % k]))
            else:
                parts.append(enc([b"INCR", b"b:counter"]))
        wire = b"".join(parts)
        t0 = time.perf_counter_ns()
        s.sendall(wire)
        got = 0
        rx = b""
        while got < pipe:
            chunk = s.recv(262144)
            if not chunk:
                raise SystemExit("connection closed")
            rx += chunk
            parsed, used = count_replies(rx, pipe - got)
            got += parsed
            seen_total += parsed
            rx = rx[used:] if used else rx
        t1 = time.perf_counter_ns()
        times.append(t1 - t0)
    s.close()
    total = sum(times)
    ops = batches * pipe
    ordered = sorted(times)
    out = {
        "ops": ops,
        "pipeline": pipe,
        "batches": batches,
        "total_ns": total,
        "ops_per_s": ops * 1e9 / total if total else 0.0,
        "batch_p50_ns": pct(ordered, 50),
        "batch_p99_ns": pct(ordered, 99),
        "op_p50_ns": pct(ordered, 50) // pipe,
        "op_p99_ns": pct(ordered, 99) // pipe,
    }
    print(json.dumps(out))
    return 0


if __name__ == "__main__":
    sys.exit(main())
