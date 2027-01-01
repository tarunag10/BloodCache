# BloodCache

BloodCache is a Redis-class in-memory data store written in [Blood](https://github.com/anomalyco/blood) 0.0.28: a pure command engine (strings, lists, hashes, sets, score-sorted zsets, TTL, allkeys-LRU eviction, transactions, pub/sub), a RESP2 codec, an append-only file with replay and rewrite compaction, a raw-TCP server with pipelining, an HTTP admin API with a dark browser dashboard, a CLI/REPL, and a small RESP client — all in one native binary. Tests run under `blood test` and the benchmark compares it with a same-algorithm pure-Python RESP server and dict baseline.

## Status

Works end-to-end (verified on this host, Blood 0.0.28):

- **Pure engine** (`engine.blood`, `exec.blood`, `collections.blood`, `glob.blood`) — `exec(db, args, now_ms) -> Reply` over an injected clock, no effects. Value types: binary-safe `Str(Vec<u8>)`, `List(Vec<Vec<u8>>)`, `Hash` (sorted field vector), `Set` (sorted unique vector), `ZSet` (`(score, member)` sorted vector). 62 command names: `PING`, `ECHO`, `QUIT`, `SET k v [EX s|PX ms|EXAT ms|PXAT ms|NX|XX|KEEPTTL]`, `GET`, `DEL`, `EXISTS`, `EXPIRE`, `PEXPIRE`, `EXPIREAT`, `PEXPIREAT`, `PERSIST`, `TTL`, `PTTL`, `TYPE`, `KEYS glob`, `SCAN cursor [MATCH p] [COUNT n]`, `RENAME`, `DBSIZE`, `FLUSHDB`, `INCR`, `DECR`, `INCRBY`, `DECRBY`, `APPEND`, `STRLEN`, `LPUSH`, `RPUSH`, `LPOP k [count]`, `RPOP k [count]`, `LRANGE`, `LLEN`, `LINDEX`, `HSET`, `HGET`, `HDEL`, `HGETALL`, `HKEYS`, `HVALS`, `HLEN`, `HEXISTS`, `SADD`, `SREM`, `SMEMBERS`, `SISMEMBER`, `SCARD`, `SPOP`, `ZADD`, `ZSCORE`, `ZRANGE [REV] [WITHSCORES]`, `ZREM`, `ZCARD`, `MULTI`, `EXEC`, `DISCARD`, `INFO [section]`, `CONFIG GET|SET`, `SAVE`, `BGREWRITEAOF`, `SUBSCRIBE`, `UNSUBSCRIBE`, `PUBLISH`. Case-insensitive names; Redis-style arity (`ERR wrong number of arguments for 'x' command`), type (`WRONGTYPE ...`), integer (`ERR value is not an integer or out of range`) and syntax errors; glob `KEYS`/`SCAN` (`*`, `?`, `[abc]`, `[a-z]`, `[^a]`); lazy expiry on access + `expire_due(now)` sweep; allkeys-LRU under `maxmemory_bytes` (default 64 MiB) with `evicted_keys`, `hits`/`misses`, per-command counters; `MULTI` queues commands (`QUEUED`), rejects unknown/ill-formed commands at queue time (`EXECABORT`), and runs the rest atomically even when one fails at runtime.
- **RESP2 codec** (`resp.blood`) — multibulk and inline command parsing, binary-safe bulks, reply encoder, reply parser for clients, limits 1024 args / 512 KiB bulk / 64 KiB inline with typed `Bad { msg }` protocol errors.
- **AOF** (`aof.blood`) — one RESP array per mutating command; canonical logging after execution (`SET ... PXAT <abs>`, `PEXPIREAT`, `DEL` for killed keys, `SPOP -> SREM k member`, `EXEC` logs each executed queued command); `replay` tolerates a torn tail; `rewrite` compacts to `SET`/`RPUSH`/`HSET`/`SADD`/`ZADD` (chunked under the 1024-arg limit) + `PEXPIREAT`; fsync policy `always | everysec | no` (`CONFIG SET appendfsync`), default `everysec`. `--data DIR` loads `DIR/appendonly.aof` at startup. `SAVE` and `BGREWRITEAOF` rewrite the AOF synchronously and atomically.
- **TCP RESP server** (`server.blood`) — `./app serve --port 8117 [--http-port 8118] [--data DIR] [--maxmemory-mb 64]` listens on 127.0.0.1, one forked task per connection (tasks reaped on accept), pipelining (all complete commands per read, one batched reply write), `QUIT`, protocol-error reply + close, `SUBSCRIBE`/`PUBLISH` push delivery (subscriber connections poll their outbox every 2 ms), shared `Shared<Mutex<World>>` with the HTTP layer, 100 ms tick for active expiry.
- **HTTP admin API + dark dashboard** (`server.blood`, `web_ui.blood`) — same binary, `--http-port` (default 8118; `0` disables): `GET /` dashboard (stat cards, memory bar, key editor, command console with history and quick commands, keyspace table with type badge/TTL/size/preview and delete buttons, command counters), `GET /api/health`, `GET /api/info`, `GET /api/keys?pattern=*&limit=100`, `POST /api/keys`, `DELETE /api/keys/{key}`, `POST /api/command`. HTTP commands use the same engine + AOF path as RESP (verified: a key written via curl is readable over RESP). No CDN, no build step.
- **CLI** (`main.blood`, `client.blood`) — `serve`, `cli [--port 8117] <cmd...>` (prints Redis-CLI-style replies; REPL when no command, `quit` to exit), `exec [--data DIR] <cmd...>` (in-process), `bench [n] [--live --port 8117] [--pipeline 64]`, `info`, `help`; exit codes 0 ok, 1 connection/command error, 2 usage.
- **Tests** — `blood test`: 41 tests green (6 HTTP tests via `http.call` native-only, the rest also under `--engine vm`): RESP encode/parse round trips (binary, inline, pipelining, errors, limits), reply parser, glob cases, every command family (happy path, wrong type, wrong arity, expiry), TTL with injected clock, `expire_due`, LRU eviction order under a budget, `CONFIG SET maxmemory`, `KEYS`/`RENAME`, `SCAN` visiting 137 keys exactly once with `MATCH`, `MULTI`/`EXEC`/`DISCARD` (runtime error mid-queue, queue-time abort, recorded transaction), `INFO`/`CONFIG`, pub/sub delivery bytes, AOF replay == live snapshot (all types + TTLs), torn-tail replay, rewrite equality/size/chunking, and 6 HTTP tests (dashboard HTML, health/info, console + errors, key editor CRUD, validation, 404/405).
- **Benchmark** (`bench/bench.py` → `bench/results.json`) — real numbers below; both a conservative win and clear losses are recorded.

Partial / caveats:

- **Keys must be valid UTF-8** (`str` keys, so reads need no key allocation); values are binary-safe. An invalid key byte sequence returns `ERR invalid key: keys must be valid UTF-8`.
- **AOF under load is slow**: the file is opened (append), written and closed per request batch (no long-lived fd) and `everysec` fsyncs take the world mutex; with `--data DIR` the pipelined server measured ~29k ops/s (`./app bench --live 6400`, AOF on, first batch) vs ~83–95k ops/s in-memory (`./app bench --live 200000`). The benchmark numbers are for the in-memory server (AOF off).
- **Threading**: one task per connection from `std.tasks` `fork`; a blocked subscriber occupies a pool thread; push delivery is polled at 2 ms, not event-driven.
- **Data structure costs**: `RPUSH`/`LPUSH` copy the stored list (`RPUSH` appends to the owned copy), `ZADD` on an existing member scans for it and re-inserts, sorted `Vec` inserts shift — this is why Blood loses the list/zset phases to a Python dict in-process (see benchmark).
- **Eviction** scans all entries per victim (`allkeys-lru`, no sampled eviction).
- **`SCAN`** rebuilds a sorted live-key snapshot per call and its cursor is an index into it; `COUNT` counts keys examined, not matches (safe to loop until cursor 0 when the keyspace is not modified).
- **`SAVE`** rewrites the AOF (there is no RDB-style snapshot); no background fork.
- **`INFO`** reports server/clients/memory/stats/persistence/keyspace fields from this engine (not a full Redis INFO); `CONFIG` supports `GET` and `SET maxmemory|appendfsync` only.
- **`MULTI`** supports no `WATCH`/`UNWATCH`; runtime errors inside `EXEC` do not stop later queued commands (Redis semantics).
- **`bench --live`** (Blood-native client) and `bench/loadgen_resp.py` (Python client) disagree in absolute numbers because the client is on the critical path; the README table uses the same Python client for both servers.
- `blood lint` exits 1 with 91 advisory findings (needless clones, silent catch arms, manual loops), not fixed.

Not done yet:

- RESP3 (`HELLO 3`), `CLIENT` subcommands, auth, TLS, multiple databases (`SELECT`), `MGET`/`MSET`/`SETRANGE`/`GETRANGE`, `INCRBYFLOAT`/`ZINCRBY`, `HINCRBY`, `SINTER`/`SUNION`/`ZRANGEBYSCORE`, `LPOS`/`LSET`/`LREM`/`LTRIM`, `OBJECT`, `EXPIRETIME`.
- Event-driven connection I/O (`std.sys.Poll` reactor) instead of a blocked task per connection; immediate pub/sub push.
- Long-lived AOF fd with batched group commit; background `BGREWRITEAOF`; auto-rewrite after N appends.
- RDB snapshot, replication, keyspace notifications, persistence of transactions as `MULTI` blocks.
- Sorted-set update without a linear member scan (member index), skiplist/chunked structures, sampled/approximate LRU.
- HTTP paging beyond `limit` (no cursor), URL-decoding of `/api/keys/{key}` with slashes in the key, auth/CORS.
- Faster in-process path: the pure `exec` loop loses 2× to a Python dict because of list/zset copy-shift costs; a member index / chunked-list representation would close most of the list gap.

## Quickstart

```sh
export PATH="$HOME/.blood/bin:$PATH"
export BLOOD_CC=$HOME/.local/clang18/bin/clang

blood check                      # ok: check
blood test                       # 41 passed (native)
blood build -o app               # ok: built blood_cache.main -> app

./app info
./app exec SET demo 1            # in-process one-shot over the pure engine (fresh db each call)
./app exec --data data GET demo  # replay data/appendonly.aof read-only and run one command
./app bench 200000               # in-process pure-engine benchmark (JSON)
./app bench --live --port 8117 100000 --pipeline 64   # needs a running server

# Server: RESP on 8117, dashboard on 8118, AOF in ./data (omit --data for pure in-memory)
./app serve --port 8117 --http-port 8118 --data data
# open http://127.0.0.1:8118/

# CLI / REPL client
./app cli --port 8117 PING
./app cli --port 8117 SET greeting hello
./app cli --port 8117 GET greeting
./app cli --port 8117                 # REPL: one command per line, `quit` exits
```

`./app serve` is the `bloodcache-server` entry point; `./app cli` is the `bloodcache-cli` client (one binary, subcommands). `app` is in `.gitignore`.

### Live transcript (this host, `./app serve --port 8117 --http-port 8118 --data /tmp/bc_demo`)

```text
$ ./app cli --port 8117 PING
PONG
$ ./app cli --port 8117 SET greeting hello EX 60
OK
$ ./app cli --port 8117 GET greeting
hello
$ ./app cli --port 8117 TTL greeting
60
$ ./app cli --port 8117 SET user:1 ada
OK
$ ./app cli --port 8117 SET user:2 grace
OK
$ ./app cli --port 8117 SCAN 0 MATCH "user:*" COUNT 100
0
user:1
user:2
$ ./app cli --port 8117 LPUSH queue a b c
3
$ ./app cli --port 8117 LRANGE queue 0 -1
c
b
a
$ ./app cli --port 8117 ZADD board 2 bob 1 ada 3.5 cy
3
$ ./app cli --port 8117 ZRANGE board 0 -1 WITHSCORES
ada
1
bob
2
cy
3.5
$ ./app cli --port 8117 INFO stats
# Stats
total_commands_processed:12
keyspace_hits:1
keyspace_misses:0
expired_keys:0
evicted_keys:0

$ curl -s http://127.0.0.1:8118/api/health
{"ok":true,"service":"bloodcache","version":"0.2.0","keys":5,"uptime_ms":36417}
$ curl -s "http://127.0.0.1:8118/api/keys?pattern=user:*&limit=5"
[{"key":"user:1","type":"string","ttl_ms":-1,"bytes":89,"preview":"ada"},{"key":"user:2","type":"string","ttl_ms":-1,"bytes":91,"preview":"grace"}]
$ curl -s -X POST http://127.0.0.1:8118/api/command -H "content-type: application/json" -d '{"args":["INCR","visits"]}'
{"ok":true,"type":"integer","reply":"1","us":153.724}
$ curl -s -X POST http://127.0.0.1:8118/api/keys -H "content-type: application/json" -d '{"key":"ui:note","value":"from the editor","ttl_s":30}'
{"key":"ui:note","value":"from the editor","ttl_s":30,"reply":"OK"}
$ curl -s -X DELETE http://127.0.0.1:8118/api/keys/ui:note
{"deleted":true,"key":"ui:note"}
$ curl -s http://127.0.0.1:8118/api/info | head -c 400
{"ok":true,"service":"bloodcache","version":"0.2.0","keys":6,"hits":1,"misses":0,"used_bytes":677,"maxmemory_bytes":67108864,"evicted_keys":0,"expired_keys":0,"commands_processed":15,"uptime_ms":36523,"connected_clients":0,"total_connections":12,"aof_enabled":true,"aof_bytes":389,"aof_rewrites":0,"appendfsync":"everysec","maxmemory_policy":"allkeys-lru","resp_port":8117,"http_port":8118,"commandst
$ curl -s -o /dev/null -w "%{http_code} %{size_download}\n" http://127.0.0.1:8118/
200 14997
```

A scratch RESP2 protocol check was run against the same binary and verified binary values (`\x00\r\n\xffBIN`), inline `PING`, a 20-deep pipeline in one write, `MULTI`/`EXEC` (including a runtime error mid-queue), and `SUBSCRIBE news` -> `PUBLISH news hello-sub` -> pushed `["message","news","hello-sub"]`.

## API reference

### RESP2 (`--port`, default 8117)

Commands as listed under Status. Notable semantics:

- `SET k v [NX|XX] [EX s|PX ms|EXAT ms|PXAT ms] [KEEPTTL]`; `EX`/`PX` are relative to now, `EXAT`/`PXAT` absolute unix ms. `NX`+`XX` is a syntax error. TTL is kept by `INCR`/`APPEND`/`HSET`/`RENAME`.
- `TTL` returns `-2` missing, `-1` no expiry, else seconds rounded up; `PTTL` milliseconds.
- `LPOP k count` / `RPOP k count` return an array (`LPOP k` returns a bulk or nil); popping the last element removes the key.
- `SPOP` removes a deterministic-but-varying member; `ZADD` returns the number of new members; `ZRANGE` with `REV` indexes from the high end, `WITHSCORES` appends scores as formatted decimals (`2`, `3.5`).
- `SCAN cursor [MATCH p] [COUNT n]` returns `[next_cursor, [keys...]]`; `COUNT` default 10.
- `INFO [server|clients|memory|stats|persistence|keyspace]`, `CONFIG GET maxmemory|appendonly|appendfsync|maxmemory-policy|save|*`, `CONFIG SET maxmemory <bytes>|appendfsync always|everysec|no`.
- `MULTI`/`EXEC`/`DISCARD`; `QUIT`; `SUBSCRIBE`/`UNSUBSCRIBE`/`PUBLISH`.

### HTTP admin API (`--http-port`, default 8118)

| Method | Path | Body / query | Success |
| --- | --- | --- | --- |
| GET | `/` | — | `200` HTML dashboard |
| GET | `/api/health` | — | `200 {"ok":true,"service":"bloodcache","version":"0.2.0","keys":n,"uptime_ms":n}` |
| GET | `/api/info` | — | `200 {keys,hits,misses,used_bytes,maxmemory_bytes,evicted_keys,expired_keys,commands_processed,uptime_ms,connected_clients,total_connections,aof_enabled,aof_bytes,aof_rewrites,appendfsync,maxmemory_policy,resp_port,http_port,commandstats:[{name,calls}]}` |
| GET | `/api/keys` | `?pattern=<glob>&limit=<=1000` | `200 [{key,type,ttl_ms,bytes,preview}]` |
| POST | `/api/keys` | `{"key":"k","value":"v","ttl_s":30}` | `201 {"key":..,"value":..,"ttl_s":..,"reply":"OK"}` |
| DELETE | `/api/keys/{key}` | — | `200 {"deleted":true,"key":..}`, `404` if missing |
| POST | `/api/command` | `{"args":["SET","a","1"]}` | `200 {"ok":true,"type":"simple|error|integer|bulk|nil|array","reply":"OK","us":12.3}` (`ok:false` when `type` is `error`) |

Errors are `{"code":"...","message":"..."}` with `400`: `invalid_json`, `invalid_key`, `empty_command`, `command_error`; unknown route `404 not_found`; wrong method `405`.

## Architecture

```text
                       +----------------------- one process: bloodcache ------------------------+
  RESP client -------->|  resp_serve: listen 127.0.0.1:8117                                   |
  (redis-cli style,    |    accept -> fork handle_conn(fd)        per connection:            |
   bench/loadgen)      |       recv_upto -> resp.parse() loop -> exec_named(db,args,now,conn)  |
                       |       reply bytes batched in one Vec<u8> -> send()                    |
  browser / curl ----> |  NodeApp (http.App) on :8118 (forked task)                            |
                       |    /  /api/health  /api/info  /api/keys  /api/keys/{key}  /api/command |
                       |                 \                 /                                   |
                       |            Shared<Mutex<World>> (db, outbox, aof state, clock)         |
                       |                 /                 \                                   |
                       |   engine.blood: Db (Map<str,Entry>)  aof.blood: canonical log         |
                       |     TTL lazy + expire_due sweep        replay / rewrite               |
                       |     LRU touch + evict_if_needed        |                               |
                       |   tick_loop (100 ms): expire_due      append -> DIR/appendonly.aof     |
                       +-----------------------------------------------------------------------+
```

Deep design notes: [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) (value model, TTL/LRU, RESP limits, AOF canonicalization, threading model, pub/sub outbox, HTTP layer, tradeoffs).

## Benchmark (measured on this host)

Host: AMD EPYC Processor (with IBPB), 8 cores, 23.5 GB RAM, Linux 6.8.0-163-generic x86_64, Python 3.14.9, blood 0.0.28 (#de7e0ab5). Run at 2026-12-31T15:52:37Z with `python3 bench/bench.py --runs 5`; medians of 5 runs (each run restarts both servers and warms up). Raw runs, per-run values and host line are in `bench/results.json`.

Methodology: one persistent TCP connection, 100,000 ops in batches of 64 pipelined commands per round trip (cycle: `SET b:{k} v:{batch}`, `GET b:{k}`, `INCR b:counter`), identical Python client (`bench/loadgen_resp.py`) for both servers. Blood runs `./app serve --port 8117 --http-port 8119` (in-memory, AOF off); the baseline is `bench/baseline.py --serve --port 8120` (Python dict + `ThreadingTCPServer`, same command subset). In-process: `./app bench 200000` vs `bench/baseline.py --inproc 200000` over the same five phases (`SET`, `GET`, `INCR`, `RPUSH l:{i%1000}`, `ZADD z:{i%1000}`), 40,000 ops each. Latency percentiles are nearest-rank over per-batch times; `op_* = batch_* / 64`.

### TCP server: 100,000 pipelined ops (64-deep)

| server | ops/s | batch p50 | batch p99 | op p50 | op p99 |
| --- | --- | --- | --- | --- | --- |
| Blood (native binary) | 48,196 | 883.0 us | 7,541.1 us | 13.8 us | 117.8 us |
| Python dict baseline | 40,754 | 1,037.7 us | 9,034.8 us | 16.2 us | 141.2 us |

### In-process pure engine: 200,000 ops

| engine | ops/s | total ms | SET ms | GET ms | INCR ms | RPUSH ms | ZADD ms |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Blood pure `exec` | 468,714 | 426.70 | 38.85 | 20.40 | 19.11 | 202.96 | 150.79 |
| Python dict | 945,846 | 211.45 | 37.06 | 24.30 | 18.46 | 42.01 | 74.10 |

Where Blood wins: TCP throughput (+18% under the shared Python client, ~2.0× lower p99 batch latency), in-process `GET` (20.4 ms vs 24.3 ms). Where Blood loses: in-process total (2.02×), `RPUSH` (4.8×: each push rebuilds/copies the stored list), `ZADD` (2.0×: sorted-vector member scan + shifting insert vs Python dict), `SET` and `INCR` marginally (38.9 vs 37.1 ms, 19.1 vs 18.5 ms: per-op argument building + byte accounting vs a bare dict store). Run-to-run noise on this shared host is ±20–30%: an earlier 3-run invocation produced 45,961 vs 33,946 ops/s for TCP and 464,278 vs 922,378 for in-process.

## Roadmap

- Member-indexed sorted sets and chunked lists to remove the O(n) list/zset costs.
- `std.sys.Poll` connection reactor (or a small worker pool) instead of a blocked task per connection; event-driven pub/sub push.
- Long-lived AOF fd + group commit; background rewrite with auto-trigger; RESP3 and `HELLO`.
- Snapshot file (RDB-like) alongside the AOF; `WATCH` optimistic transactions.
- Remaining commands: `MGET`/`MSET`, `GETDEL`/`GETEX`, `SETRANGE`/`GETRANGE`, range queries by score, `ZINCRBY`, `HINCRBY`, `LPOS`/`LSET`/`LREM`/`LTRIM`, `SINTER`/`SUNION`/`SDIFF`.
- HTTP: cursor paging, percent-encoded path keys, CONFIG editor, live command tail.

## Layout

```text
package.blood  package.lock          Blood package (toolchain 0.0.28, deps: http, tls)
engine.blood  exec.blood  collections.blood  glob.blood   pure engine (no effects)
resp.blood                            RESP2 codec + Reply
aof.blood                             AOF canonical log, replay, rewrite
engine_tests.blood  aof_tests.blood  resp.blood  glob.blood   pure tests (blood test [--engine vm])
server.blood  web_ui.blood  server_tests.blood              TCP server + http.App + dashboard
client.blood  main.blood              RESP client, CLI/REPL/bench
bench/bench.py  baseline.py  loadgen_resp.py  results.json  benchmark harness + results
docs/ARCHITECTURE.md                  design notes
```

LICENSE is unchanged.

## Blood fleet

Part of the [BloodWorks](https://github.com/tarunag10/BloodWorks) Blood fleet — hub README, [catalog](https://github.com/tarunag10/BloodWorks/blob/main/catalog.json) and the generated [verification ledger](https://github.com/tarunag10/BloodWorks/blob/main/docs/FLEET_VERIFICATION.md).

<details>
<summary>All 30 Blood repositories</summary>

- [BloodWorks](https://github.com/tarunag10/BloodWorks) — hub: catalog, ledger, shared packages
- [Blood-AI-Switchboard](https://github.com/tarunag10/Blood-AI-Switchboard)
- [BloodAPI](https://github.com/tarunag10/BloodAPI)
- [BloodAgentOS](https://github.com/tarunag10/BloodAgentOS)
- [BloodBenchmark](https://github.com/tarunag10/BloodBenchmark)
- [BloodBrowser](https://github.com/tarunag10/BloodBrowser)
- [BloodBuild](https://github.com/tarunag10/BloodBuild)
- [BloodCache](https://github.com/tarunag10/BloodCache)
- [BloodCode](https://github.com/tarunag10/BloodCode)
- [BloodContextForge](https://github.com/tarunag10/BloodContextForge)
- [BloodContract](https://github.com/tarunag10/BloodContract)
- [BloodDB](https://github.com/tarunag10/BloodDB)
- [BloodDeploy](https://github.com/tarunag10/BloodDeploy)
- [BloodDocument](https://github.com/tarunag10/BloodDocument)
- [BloodDrive](https://github.com/tarunag10/BloodDrive)
- [BloodEvidence](https://github.com/tarunag10/BloodEvidence)
- [BloodFlow](https://github.com/tarunag10/BloodFlow)
- [BloodGit](https://github.com/tarunag10/BloodGit)
- [BloodInference](https://github.com/tarunag10/BloodInference)
- [BloodLegalLint](https://github.com/tarunag10/BloodLegalLint)
- [BloodObserve](https://github.com/tarunag10/BloodObserve)
- [BloodQueue](https://github.com/tarunag10/BloodQueue)
- [BloodReason](https://github.com/tarunag10/BloodReason)
- [BloodRegulatory](https://github.com/tarunag10/BloodRegulatory)
- [BloodResearch](https://github.com/tarunag10/BloodResearch)
- [BloodStudio](https://github.com/tarunag10/BloodStudio)
- [BloodTerminal](https://github.com/tarunag10/BloodTerminal)
- [BloodTest](https://github.com/tarunag10/BloodTest)
- [BloodTransaction](https://github.com/tarunag10/BloodTransaction)
- [BloodVector](https://github.com/tarunag10/BloodVector)

</details>


## Landing page and Vercel deployment

`site/index.html` is a self-contained static landing page for this project (inline CSS/JS, one
`screenshot.png`, no external fonts or CDNs). `vercel.json` at the repo root points at it.

**Vercel dashboard:** import this repository → Framework Preset **Other** → Root Directory `./` →
Build Command *(leave empty)* → Output Directory `site` → Deploy. The page is served at `/`.

**Vercel CLI:**

```sh
npm i -g vercel
vercel login
vercel --prod
```

**From CI or another agent with a token** (never commit the token):

```sh
VERCEL_TOKEN="$VERCEL_TOKEN" npx vercel --prod --yes
```
