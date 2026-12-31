# BloodCache

A Redis-class in-memory data store written in [Blood](https://github.com/anomalyco/blood) 0.0.28:
RESP protocol server, TTL, LRU eviction, AOF persistence with rewrite, pub/sub, MULTI/EXEC,
an HTTP JSON API, a browser dashboard, tests, and a measured benchmark.

Status: **in build** — see the roadmap at the end of this file.

## Planned surface

- RESP2/RESP3 wire server on `--port 8117` (inline + bulk strings, pipelining)
- Commands: `SET/GET/DEL/EXISTS/EXPIRE/TTL/INCR/DECR/APPEND/STRLEN/KEYS/SCAN/TYPE/RENAME`,
  `LPUSH/RPUSH/LPOP/RPOP/LRANGE/LLEN`, `HSET/HGET/HDEL/HGETALL/HKEYS/HLEN`,
  `SADD/SREM/SMEMBERS/SISMEMBER/SCARD`, `ZADD/ZRANGE/ZSCORE/ZREM/ZCARD` (score-sorted),
  `PUBLISH/SUBSCRIBE/UNSUBSCRIBE`, `MULTI/EXEC/DISCARD`, `PING/INFO/DBSIZE/FLUSHDB/CONFIG GET`,
  `SAVE/BGREWRITEAOF`
- TTL with lazy + active expiry; maxmemory with allkeys-lru eviction
- AOF: append-only command log with fsync policy, replay on start, rewrite compaction
- HTTP API + dashboard: `/api/keys`, `/api/info`, `/api/command`, live metrics
- Benchmarks vs a same-algorithm Python RESP server and vs a Python dict baseline
