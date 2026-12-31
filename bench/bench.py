#!/usr/bin/env python3
"""Measures BloodCache against the pure-Python same-algorithm baseline.

Two comparisons, both on a persistent connection with 64-deep pipelining where applicable:

  1. TCP server req/s + latency: `bench/loadgen_resp.py` drives (a) the Blood binary
     `./app serve --port 8117` (in-memory: no --data, so no AOF) and (b) `bench/baseline.py
     --serve` (Python dict + socket server) with the identical SET/GET/INCR mix.
     Every server is restarted for each run; each run is preceded by a short warm-up.
  2. In-process memory-speed ceiling: `./app bench N` (pure `exec` loop over the Blood engine)
     vs `bench/baseline.py --inproc N` (the same 5 phases over a Python dict).

Runs (default 3) are interleaved Blood/Python so host noise hits both; the median of each metric
is reported. Writes bench/results.json and prints a markdown table.

Usage (from repo root, after `blood build -o app`):
    ~/.hermes/cache/scratch/bench-venv/bin/python bench/bench.py [--runs 3] [--ops 100000]
"""
from __future__ import annotations

import argparse
import json
import os
import platform
import socket
import statistics
import subprocess
import sys
import time
from datetime import datetime, timezone

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BENCH = os.path.join(ROOT, "bench")
PY = sys.executable
BLOOD_PORT = 8117
BLOOD_HTTP_PORT = 8119
PY_PORT = 8120


def host_info() -> dict:
    cpu = "unknown"
    try:
        with open("/proc/cpuinfo", "r", encoding="utf-8") as f:
            for line in f:
                if line.startswith("model name"):
                    cpu = line.split(":", 1)[1].strip()
                    break
    except OSError:
        pass
    mem_gb = None
    try:
        with open("/proc/meminfo", "r", encoding="utf-8") as f:
            for line in f:
                if line.startswith("MemTotal:"):
                    mem_gb = round(int(line.split()[1]) / 1024 / 1024, 1)
                    break
    except OSError:
        pass
    try:
        blood_version = subprocess.run(["blood", "--version"], capture_output=True, text=True).stdout.strip()
    except OSError:
        blood_version = "unknown"
    return {
        "platform": platform.platform(),
        "machine": platform.machine(),
        "cpu": cpu,
        "cores": os.cpu_count(),
        "mem_gb": mem_gb,
        "python": platform.python_version(),
        "blood": blood_version,
        "timestamp_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }


def run_json(cmd: list[str], cwd: str = ROOT) -> dict:
    p = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True)
    if p.returncode != 0:
        raise SystemExit(f"command failed ({p.returncode}): {' '.join(cmd)}\n{p.stderr}\n{p.stdout}")
    line = p.stdout.strip().splitlines()[-1]
    try:
        return json.loads(line)
    except json.JSONDecodeError as e:
        raise SystemExit(f"bad JSON from {' '.join(cmd)}: {e}\n{line}")


def wait_port(port: int, timeout: float = 8.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            s = socket.create_connection(("127.0.0.1", port), timeout=0.5)
            s.sendall(b"*1\r\n$4\r\nPING\r\n")
            data = s.recv(64)
            s.close()
            if data.startswith(b"+PONG"):
                return
        except OSError:
            time.sleep(0.05)
    raise SystemExit(f"server on port {port} did not answer PING")


def start(cmd: list[str]) -> subprocess.Popen:
    return subprocess.Popen(cmd, cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def stop(p: subprocess.Popen) -> None:
    p.terminate()
    try:
        p.wait(timeout=5)
    except subprocess.TimeoutExpired:
        p.kill()
        p.wait(timeout=5)


def median(xs: list[float]) -> float:
    return statistics.median(xs)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--ops", type=int, default=100_000)
    ap.add_argument("--inproc-n", type=int, default=200_000)
    ap.add_argument("--pipeline", type=int, default=64)
    ap.add_argument("--app", default=os.path.join(ROOT, "app"))
    a = ap.parse_args()
    if not os.path.exists(a.app):
        raise SystemExit("missing ./app - run `blood build -o app` first")

    raw = {"blood_tcp": [], "python_tcp": [], "blood_inproc": [], "python_inproc": []}

    for i in range(a.runs):
        # Blood TCP server (in-memory: no --data, so the AOF is off)
        srv = start([a.app, "serve", "--port", str(BLOOD_PORT), "--http-port", str(BLOOD_HTTP_PORT)])
        try:
            wait_port(BLOOD_PORT)
            # warm-up then measured run
            run_json([PY, os.path.join(BENCH, "loadgen_resp.py"), "--port", str(BLOOD_PORT), "--ops", "6400", "--pipeline", str(a.pipeline)])
            b = run_json([PY, os.path.join(BENCH, "loadgen_resp.py"), "--port", str(BLOOD_PORT), "--ops", str(a.ops), "--pipeline", str(a.pipeline)])
        finally:
            stop(srv)
        # Python baseline server
        psrv = start([PY, os.path.join(BENCH, "baseline.py"), "--serve", "--port", str(PY_PORT)])
        try:
            wait_port(PY_PORT)
            run_json([PY, os.path.join(BENCH, "loadgen_resp.py"), "--port", str(PY_PORT), "--ops", "6400", "--pipeline", str(a.pipeline)])
            p = run_json([PY, os.path.join(BENCH, "loadgen_resp.py"), "--port", str(PY_PORT), "--ops", str(a.ops), "--pipeline", str(a.pipeline)])
        finally:
            stop(psrv)
        assert b["ops"] == p["ops"], (b["ops"], p["ops"])
        raw["blood_tcp"].append(b)
        raw["python_tcp"].append(p)
        # in-process
        bi = run_json([a.app, "bench", str(a.inproc_n)])
        pi = run_json([PY, os.path.join(BENCH, "baseline.py"), "--inproc", str(a.inproc_n)])
        assert bi["ops"] == pi["ops"] and bi["hits"] == pi["hits"], (bi, pi)
        raw["blood_inproc"].append(bi)
        raw["python_inproc"].append(pi)
        print(f"run {i + 1}/{a.runs}: blood_tcp={b['ops_per_s']:.0f} ops/s  python_tcp={p['ops_per_s']:.0f} ops/s  "
              f"blood_inproc={bi['ops_per_s']:.0f}  python_inproc={pi['ops_per_s']:.0f}", flush=True)

    def med_tcp(key: str, field: str) -> float:
        return median([r[field] for r in raw[key]])

    def med_inproc(key: str, field: str) -> float:
        return median([r[field] for r in raw[key]])

    tcp = {
        "blood": {
            "ops": raw["blood_tcp"][0]["ops"],
            "ops_per_s": med_tcp("blood_tcp", "ops_per_s"),
            "batch_p50_ns": med_tcp("blood_tcp", "batch_p50_ns"),
            "batch_p99_ns": med_tcp("blood_tcp", "batch_p99_ns"),
            "op_p50_ns": med_tcp("blood_tcp", "op_p50_ns"),
            "op_p99_ns": med_tcp("blood_tcp", "op_p99_ns"),
        },
        "python": {
            "ops": raw["python_tcp"][0]["ops"],
            "ops_per_s": med_tcp("python_tcp", "ops_per_s"),
            "batch_p50_ns": med_tcp("python_tcp", "batch_p50_ns"),
            "batch_p99_ns": med_tcp("python_tcp", "batch_p99_ns"),
            "op_p50_ns": med_tcp("python_tcp", "op_p50_ns"),
            "op_p99_ns": med_tcp("python_tcp", "op_p99_ns"),
        },
    }
    inproc = {
        "blood": {
            "n": a.inproc_n,
            "ops": raw["blood_inproc"][0]["ops"],
            "ops_per_s": med_inproc("blood_inproc", "ops_per_s"),
            "total_ns": med_inproc("blood_inproc", "total_ns"),
            "set_ns": med_inproc("blood_inproc", "set_ns"),
            "get_ns": med_inproc("blood_inproc", "get_ns"),
            "incr_ns": med_inproc("blood_inproc", "incr_ns"),
            "rpush_ns": med_inproc("blood_inproc", "rpush_ns"),
            "zadd_ns": med_inproc("blood_inproc", "zadd_ns"),
        },
        "python": {
            "n": a.inproc_n,
            "ops": raw["python_inproc"][0]["ops"],
            "ops_per_s": med_inproc("python_inproc", "ops_per_s"),
            "total_ns": med_inproc("python_inproc", "total_ns"),
            "set_ns": med_inproc("python_inproc", "set_ns"),
            "get_ns": med_inproc("python_inproc", "get_ns"),
            "incr_ns": med_inproc("python_inproc", "incr_ns"),
            "rpush_ns": med_inproc("python_inproc", "rpush_ns"),
            "zadd_ns": med_inproc("python_inproc", "zadd_ns"),
        },
    }
    losses: list[str] = []
    if tcp["blood"]["ops_per_s"] < tcp["python"]["ops_per_s"]:
        losses.append(f"TCP throughput: Blood {tcp['blood']['ops_per_s']:,.0f} ops/s below Python baseline {tcp['python']['ops_per_s']:,.0f} ops/s")
    if tcp["blood"]["batch_p50_ns"] > tcp["python"]["batch_p50_ns"]:
        losses.append("TCP batch p50 latency: Blood slower than the Python baseline")
    if inproc["blood"]["ops_per_s"] < inproc["python"]["ops_per_s"]:
        losses.append(f"in-process: Blood {inproc['blood']['ops_per_s']:,.0f} ops/s below Python dict {inproc['python']['ops_per_s']:,.0f} ops/s "
                      f"({inproc['python']['ops_per_s'] / inproc['blood']['ops_per_s']:.2f}x)")
    for phase in ("set", "get", "incr", "rpush", "zadd"):
        if inproc["blood"][f"{phase}_ns"] > inproc["python"][f"{phase}_ns"]:
            losses.append(f"in-process {phase.upper()}: Blood {inproc['blood'][f'{phase}_ns'] / 1e6:.1f} ms > Python {inproc['python'][f'{phase}_ns'] / 1e6:.1f} ms")

    out = {
        "host": host_info(),
        "methodology": {
            "tcp": f"bench/loadgen_resp.py --ops {a.ops} --pipeline {a.pipeline} (one persistent TCP connection, batch of {a.pipeline} commands per round trip, SET/GET/INCR mix); each server restarted per run, 6400-op warm-up first",
            "blood_server": "./app serve --port 8117 --http-port 8119 (in-memory, AOF off)",
            "python_server": "bench/baseline.py --serve --port 8120 (dict + ThreadingTCPServer, same command subset)",
            "inproc": f"./app bench {a.inproc_n} vs bench/baseline.py --inproc {a.inproc_n} (same 5 phases x {a.inproc_n // 5} ops: SET, GET, INCR, RPUSH, ZADD)",
            "runs": a.runs,
            "aggregation": "median over runs",
            "percentiles": "nearest-rank over per-batch latencies; op_* = batch_* / pipeline",
        },
        "tcp": tcp,
        "inproc": inproc,
        "losses": losses,
        "raw_runs": raw,
    }
    with open(os.path.join(BENCH, "results.json"), "w", encoding="utf-8") as f:
        json.dump(out, f, indent=1)

    us = lambda ns: f"{ns / 1e3:.1f}"
    ms = lambda ns: f"{ns / 1e6:.2f}"
    print()
    print(f"### TCP server: {a.ops:,} pipelined ops ({a.pipeline}-deep), medians of {a.runs} runs")
    print("| server | ops/s | batch p50 | batch p99 | op p50 | op p99 |")
    print("| --- | --- | --- | --- | --- | --- |")
    for label, key in (("Blood (native binary)", "blood"), ("Python dict baseline", "python")):
        m = tcp[key]
        print(f"| {label} | {m['ops_per_s']:,.0f} | {us(m['batch_p50_ns'])} us | {us(m['batch_p99_ns'])} us | {us(m['op_p50_ns'])} us | {us(m['op_p99_ns'])} us |")
    print()
    print(f"### In-process pure engine: {a.inproc_n:,} ops, medians of {a.runs} runs")
    print("| engine | ops/s | total ms | SET ms | GET ms | INCR ms | RPUSH ms | ZADD ms |")
    print("| --- | --- | --- | --- | --- | --- | --- | --- |")
    for label, key in (("Blood pure `exec`", "blood"), ("Python dict", "python")):
        m = inproc[key]
        print(f"| {label} | {m['ops_per_s']:,.0f} | {ms(m['total_ns'])} | {ms(m['set_ns'])} | {ms(m['get_ns'])} | {ms(m['incr_ns'])} | {ms(m['rpush_ns'])} | {ms(m['zadd_ns'])} |")
    print()
    if losses:
        print("Losses (Blood slower):")
        for l in losses:
            print(f"- {l}")
    else:
        print("No losses recorded.")
    print(f"\nwrote bench/results.json at {time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())}")


if __name__ == "__main__":
    main()
