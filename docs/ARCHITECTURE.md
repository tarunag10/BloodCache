# BloodCache architecture

BloodCache is one pure command engine plus three shells that share it: a raw-TCP RESP2 server, an
`http.App` admin API that serves the inline dashboard, and a CLI. Everything lives in the package
`blood_cache` (Blood 0.0.28); the only library dependency is `http` (which pulls `tls`).

```text
                 +----------------------------- process: bloodcache -----------------------------+
  RESP client -->|  resp.blood: parse() ---------> exec.blood / collections.blood (pure engine)   |
  (redis-cli,    |  TCP listener + fork/conn         ^   |                                       |
   loadgen)      |  handle_conn (server.blood)       |   v                                       |
                 |        |                         Db (engine.blood): std.Map<str, Entry>        |
                 |        +-- World (mutex) ---------->+-- Value enum, used_bytes, LRU tick     |
  browser  ----->|  http.App NodeApp: /api/* , /    |   +-- txns / channels / outbox / counters   |
  (curl)         |        |                         +---------+---------------------------------+
                 |        +-- aof.blood: canonical log, replay, rewrite  -> DIR/appendonly.aof  |
                 +-----------------------------------------------------------------------------+
```

## Modules

| file | role |
| --- | --- |
| `engine.blood` | `Value` (`Str(Vec<u8>)`, `List(Vec<Vec<u8>>)`, `Hash(Vec<Field>)`, `Set(Vec<Vec<u8>>)`, `ZSet(Vec<ZItem>)`), `Entry { value, expire_at_ms, last_used_ms }`, `Db`, TTL lookup (`Db.lookup`, lazy expiry), `expire_due` sweep, `Db.store` (byte accounting), LRU `evict_if_needed`, glob key listing, `info_text`, pub/sub registry + delivery outbox, transaction map, admin rows (`key_infos`), deterministic `snapshot_text`. |
| `exec.blood` | `exec(db, args, now_ms) -> Reply` and `exec_conn(db, args, now_ms, conn)`; arity table `command_arity`, write-command set, MULTI queueing + canonical recording, string keyspace commands, transactions, CONFIG/INFO/SAVE/BGREWRITEAOF, pub/sub. |
| `collections.blood` | List, hash, set and sorted-set commands; binary search helpers (`bs_bytes`, `bs_fields`, `bs_zset`). |
| `resp.blood` | `Reply` enum + encoder, RESP2 command parser (`*N` multibulk and inline), `parse_reply` for clients, `args_from_line`, limits (512 KiB bulk, 1024 args, 64 KiB inline). |
| `glob.blood` | Byte glob matcher: `*`, `?`, `[abc]`, `[a-z]`, `[^a]`/`[!a]`; no `\` escapes. |
| `aof.blood` | `aof_commands` (canonical write logs), `encode_commands`, `replay(bytes, maxmemory) -> Db`, `rewrite(db, now) -> Vec<u8>` compaction. |
| `server.blood` | `World` (shared state + clock), `execute_and_log` (exec + AOF + outbox), AOF file append/sync/rewrite, raw-TCP listener (`resp_serve`, `handle_conn`), tick loop (active expiry), `http.App` layer `NodeApp`, `/api/*` handlers, `serve_both`. |
| `web_ui.blood` | `INDEX_HTML`: dark dashboard (stat cards, memory bar, key editor, command console, keyspace table, command counters), no CDN. |
| `client.blood` | Blocking RESP client: `client_command`, `client_pipeline` (used by `cli`, REPL and `bench --live`). |
| `main.blood` | CLI: `serve`, `cli` (+REPL), `exec`, `bench` (in-process and `--live`), `info`, `help`. |

## Value model and data structures

* **Keyspace** is `std.Map<str, Entry>` (SwissTable). Key lookup is one hash probe; keys must be
  valid UTF-8, values are raw bytes. `Entry` stores the expiry (`0` = none) and the LRU stamp.
* **Strings** are `Vec<u8>`.
* **Lists** are `Vec<Vec<u8>>`; `LPUSH/RPUSH/LPOP/RPOP/LRANGE/LINDEX/LLEN`.
* **Hashes** are a sorted `Vec<Field>` (binary search on the field bytes); `HSET`/`HDEL` shift.
* **Sets** are a sorted unique `Vec<Vec<u8>>` (binary search); `SPOP` picks an index from a
  multiplicative hash of the LRU tick, so it varies between calls and is replayable via the logged
  `SREM`.
* **Sorted sets** are a `Vec<ZItem>` kept sorted by `(score, member)`. `ZADD` of a new member is a
  binary search + `Vec.insert`; updating an existing member scans for it and re-inserts
  (O(n) for large sets). `ZRANGE ... REV` indexes from the end.

Byte accounting: `entry_bytes = key.len + 64 + value_bytes`, where `value_bytes` is a fixed
per-variant overhead plus payload bytes. `Db.used_bytes` is maintained incrementally by
`Db.store`/`Db.drop_key`, so the eviction check is O(1) in the common case.

## Expiry and LRU

* `now_ms` is injected into every pure command. The server derives it from a wall clock captured at
  startup plus `std.perf.now_ns()` elapsed, so the engine never calls a clock.
* **Lazy expiry**: `Db.lookup` removes a key whose `expire_at_ms <= now` before answering.
  The read path doubles as the LRU touch: `Db.lookup` stamps `last_used_ms = Db.tick(now)` in place
  (`index_of_str_opt` + `with_value_mut`), where `tick` is a monotonically increasing counter seeded
  from `now_ms`, giving strict LRU order even for accesses in the same millisecond.
* **Active expiry**: `expire_due(db, now)` returns and removes all due keys; the server's tick task
  calls it every 100 ms.
* **Allkeys-LRU**: after every write that leaves `used_bytes > maxmemory_bytes`,
  `evict_if_needed` scans the value view for the smallest `last_used_ms`, removes that key, and
  repeats. Evictions increment `evicted_keys`; the scan is O(n) per victim.

## RESP2 codec

`resp.parse(buf) -> Parsed` returns `Ok { args, used }`, `NeedMore`, or `Bad { msg }`.
Multibulk (`*N`) requires `$len` bulks; inline reads one `\n`-terminated line, splits on spaces/tabs,
and tolerates `\r\n`. Limits: `MAX_ARGS=1024`, `MAX_BULK_BYTES=512 KiB`, `MAX_INLINE_BYTES=64 KiB`;
violations are `Bad` results that the server writes as `-ERR Protocol error: ...` before closing.
Replies are `Reply.Simple|Err|Int|Bulk|Nil|Array`, encoded by `Reply.to_bytes` /
`Reply.push_into`. `parse_reply` is the inverse for the CLI/bench client.

## AOF

Format: a stream of RESP arrays, one per command (`*N\r\n$3\r\nSET\r\n...`), appended to
`DIR/appendonly.aof`. Replay is `resp.parse` in a loop with `now_ms = 0`; the first `NeedMore` or
`Bad` ends the loop (torn tail tolerated, earlier records kept), then the server sweeps expired keys.

Canonical logging (`aof_commands`) happens after the command ran, from its reply and the live entry:

| command | logged as |
| --- | --- |
| `SET` (OK) | `SET k v [PXAT <abs ms>]` (NX/XX resolved; `KEEPTTL` becomes `PXAT`; nil reply logs nothing) |
| `EXPIRE`/`PEXPIRE`/`EXPIREAT`/`PEXPIREAT` (1) | `PEXPIREAT k <abs ms>`, or `DEL k` when the key was removed |
| `PERSIST` (1) | `PERSIST k` |
| `SPOP` (member) | `SREM k member` |
| `EXEC` | each executed queued command, canonicalized the same way (`take_last_tx`) |
| anything else mutating | verbatim |

`rewrite(db, now)` compacts to minimal rebuild commands per live key: `SET`, `RPUSH`/`HSET`/`SADD`
in chunks of 500, `ZADD` in chunks of 250 (below the 1024-arg parser limit), plus `PEXPIREAT` for
keys with a TTL. The server's `rewrite_aof` writes it atomically (`Fs.write_atomic`) and fsyncs.

fsync policy (`CONFIG SET appendfsync always|everysec|no`, default `everysec`): the file is opened in
append mode, written, and closed per request batch; `always` fsyncs every batch, `everysec` fsyncs
when at least 1000 ms passed since the last sync, `no` never fsyncs. `SAVE` and `BGREWRITEAOF` both
run the rewrite synchronously.

## Server runtime

One process, two listeners, one `Shared<Mutex<World>>` (`server.blood`):

* `serve_both` creates the `World` (loading the AOF when `--data DIR` is given), then inside a
  `scope`: forks `http_serve` (the `NodeApp` layer on `http.serve(http_port)`) and `tick_loop`
  (active expiry every 100 ms), and runs `resp_serve` on the main task.
* `resp_serve` listens on `127.0.0.1:port` (`backlog 128`), accepts, and `fork`s one task per
  connection; the accepted `std.os.Fd` (a linear value) is handed to the task through a
  `Shared<Mutex<Vec<Option<Fd>>>>` handoff slot because `fork` cannot capture linear locals. Finished
  tasks are reaped from a `Vec<Task>` on every accept iteration.
* `handle_conn` is blocking: `recv_upto` into a `std.bytes.Bytes`, parse and execute every complete
  command in the buffer (pipelining: all replies are encoded into one `tx: Vec<u8>` and sent with one
  `send`), then loop. `QUIT` replies and closes; protocol errors reply and close.
* Each command takes the world mutex once in `execute_and_log`: `exec_named`, AOF append for writes
  or `EXEC`, AOF rewrite for `SAVE`/`BGREWRITEAOF`, outbox queueing for `PUBLISH`.
* **Pub/sub**: `SUBSCRIBE` records the connection id on the channel in the engine. `PUBLISH` returns
  the subscriber count and appends `*3 message ch payload` bytes per subscriber to `Db.deliveries`;
  the server moves them into `World.outbox[conn]`. While a connection is subscribed, `handle_conn`
  switches the socket to non-blocking, drains its outbox, tries a non-blocking read, sleeps 2 ms, and
  repeats until a command arrives or `UNSUBSCRIBE` empties its subscriptions. Push latency is
  therefore 0–2 ms.
* `World.now_ms()` = startup wall ms + elapsed `std.perf.now_ns()`; `INFO`/`/api/info` uptime uses
  the same clock.
* `MULTI` state, subscriptions and the outbox are keyed by connection id; `finish_conn` clears them.

## HTTP admin API

`NodeApp` is an `http.App` layer over the same `Shared<Mutex<World>>`, so HTTP-issued commands are
executed with `execute_local` (conn id 0) and go through the same AOF logging. Routes are matched by
`req.route_id()` in order: `/`, `/api/health`, `/api/info`, `/api/keys` (GET/POST),
`/api/keys/{key}` (DELETE), `/api/command` (POST). Request bodies decode with `@derive(std.Json)`
structs (`SetKeyIn { key, value, ttl_s: Option<u64> }`, `CommandIn { args: Vec<str> }`); responses
are built with a small JSON writer (`json_str` escapes quotes, backslashes and control bytes).
The only dependency on `Fs` inside the layer is AOF logging.

## Benchmarks

`bench/bench.py` restarts the Blood server (`./app serve --port 8117 --http-port 8119`, in-memory so
AOF is off) and the Python baseline server (`bench/baseline.py --serve --port 8120`, dict +
`ThreadingTCPServer`) for each run, warms each with 6400 ops, then drives `bench/loadgen_resp.py`
(same Python client for both) with 100k pipelined ops in batches of 64 (SET/GET/INCR cycle) and
records per-batch latency. In-process numbers come from `./app bench 200000` and
`bench/baseline.py --inproc 200000`, which run the same five phases over the engine / a dict. The
client is Python for both servers, so the TCP comparison includes a Python client on the critical
path; `./app bench --live` is the Blood-native client variant.

## Known limits

* Keys must be UTF-8 (values are binary-safe); `str` keys avoid per-lookup key allocations.
* One mutex for the whole keyspace and file I/O for AOF happens while holding it.
* `ZADD` on an existing member and every `RPUSH`/`LPUSH` copy or shift stored elements.
* `SCAN` rebuilds the sorted live-key list per call; `COUNT` counts keys examined.
* RESP2 only (no `HELLO`/RESP3, no `WATCH`, no `CLIENT` subcommands), no auth.
