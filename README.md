# Redis From Scratch

A Redis-compatible server written in pure Python. It speaks RESP2 over raw TCP sockets, so the standard `redis-cli` and client libraries can connect to it. It implements strings with expiry, lists (including blocking pops), streams, transactions, pub/sub, sorted sets, bitmaps, geospatial indexes, master/replica replication, RDB loading, AOF persistence, and ACL-based authentication.

The only third-party dependency is [`sortedcontainers`](https://pypi.org/project/sortedcontainers/), used for sorted-set ordering.

## Requirements

- Python 3.12 or newer
- `pip install sortedcontainers`

## Running

The entry point uses package-relative imports, so run it as a module from the project root (adjust `app` to your package directory name):

```bash
python -m app.main                        # listens on localhost:6379
python -m app.main --port 6380
```

Connect with any Redis client:

```bash
redis-cli -p 6379
```

### Command-line options

| Option | Default | Description |
|---|---|---|
| `--port` | `6379` | TCP port to listen on |
| `--replicaof "<host> <port>"` | none | Start as a replica of the given master |
| `--dir` | current directory | Directory for the RDB file and AOF directory |
| `--dbfilename` | none | RDB file to load at startup (read-only) |
| `--appendonly` | `no` | Set to `yes` to enable AOF persistence |
| `--appenddirname` | `appendonlydir` | Directory (inside `--dir`) holding AOF files |
| `--appendfilename` | `appendonly.aof` | Base name of the AOF files |
| `--appendfsync` | `everysec` | Accepted but currently ignored; every write is fsynced |

### Replication example

```bash
python -m app.main --port 6379
python -m app.main --port 6380 --replicaof "localhost 6379"
```

## Architecture

```
main.py      Server loop, RESP parser, connection handling, RDB/AOF loading,
             replica handshake, background threads
commands.py  Command implementations (Commands class), dispatch table
             (COMMAND_REGISTRY) and build_response(), the central dispatcher
helper.py    RESP encoding helper, stream ID generation, RDB length decoding,
             AOF writer, ZSET class, geohash encode/decode and distance
config.py    Global server state (Config) and per-connection state (thread_config)
```

**Concurrency model.** The server uses one thread per client connection, plus two daemon threads: one that actively expires keys (every 10 ms) and one that forwards propagated write commands to replicas. Per-connection state (transaction queue, watched keys, authenticated user) lives in a `threading.local`. Global state (the keyspace, replica registry, pub/sub subscriptions) lives as class attributes on `Config`.

**Data model.** Every key maps to a `[value, meta]` pair in `Config.data`. `meta` records the value type, the last update time in milliseconds, and an optional TTL. Expiry is evaluated both lazily (on `GET` and `TYPE`) and actively (by the background thread).

**Request flow.** `handle_connection` parses a RESP array into a list of byte strings and calls `build_response`, which checks authentication, subscribed-mode restrictions, and `MULTI` queuing before dispatching to the command handler. Successful dispatch of a write command also appends it to the replica queue and the AOF.

## Supported commands

| Area | Commands |
|---|---|
| Connection | `PING`, `ECHO`, `AUTH`, `ACL WHOAMI`, `ACL GETUSER`, `ACL SETUSER` |
| Strings | `GET`, `SET` (with `EX` / `PX`), `INCR`, `STRLEN`, `TYPE` |
| Lists | `RPUSH`, `LPUSH`, `LRANGE`, `LLEN`, `LPOP` (with count), `BLPOP` |
| Streams | `XADD` (explicit, `ms-*`, and `*` IDs), `XRANGE` (with `-` / `+`), `XREAD` (with `BLOCK` and `$`) |
| Transactions | `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH` |
| Pub/Sub | `SUBSCRIBE`, `UNSUBSCRIBE`, `PUBLISH` |
| Sorted sets | `ZADD`, `ZRANK`, `ZRANGE`, `ZCARD`, `ZSCORE`, `ZREM` |
| Bitmaps | `SETBIT`, `GETBIT`, `BITCOUNT`, `BITOP` (`AND`, `OR`) |
| Geo | `GEOADD`, `GEOPOS`, `GEODIST`, `GEOSEARCH` (`FROMLONLAT` + `BYRADIUS`) |
| Server | `INFO` (`replication` section), `CONFIG GET`, `KEYS` |
| Replication | `REPLCONF`, `PSYNC`, `WAIT` |

## Implementation notes

### Expiry
`SET key value PX ms` or `EX s` stores the TTL in `meta["exp_ms"]`, relative to `meta["update_ms"]`. A key is considered expired once `now - update_ms > exp_ms`.

### Streams
Entries are stored as `[ms, seq, {field: value}]` in an append-only list, which stays sorted by ID. `XRANGE` and `XREAD` use binary search (`bisect`) to find range boundaries in O(log n). `XREAD BLOCK` polls until a newer entry arrives or the timeout expires; `$` resolves to the last ID at call time.

### Transactions
Inside `MULTI`, commands are queued and answered with `+QUEUED`. `EXEC` first validates the keys registered with `WATCH` by comparing each key's recorded `update_ms` with its current value, aborting with a null reply on any mismatch, and otherwise runs the queued commands in order and returns their replies as a single array.

### Sorted sets and geo
Sorted sets are a `ZSET` class pairing a `dict` (member to score) with a `SortedSet` of `(score, member)` tuples, giving O(log n) insertion and rank lookup. Geo commands are built on top of sorted sets: `GEOADD` stores a 52-bit interleaved geohash of the coordinates as the score (26 bits per axis, latitude clamped to ±85.05112878°). Decoding returns the center of the geohash cell, and distances use the haversine formula with Redis's Earth radius constant.

### Replication
A replica performs the standard handshake (`PING`, `REPLCONF listening-port`, `REPLCONF capa psync2`, `PSYNC ? -1`) and receives an empty RDB snapshot. The master then forwards every write command, re-encoded as RESP, through a single queue drained by a background thread. Both sides track a replication offset in bytes. `WAIT` sends `REPLCONF GETACK *` to all replicas and counts those whose acknowledged offset has caught up.

### Persistence
- **RDB:** a startup-only loader for string keys, including millisecond and second expiries. Keys that have already expired are skipped.
- **AOF:** with `--appendonly yes`, a manifest and an incremental file are created under `<dir>/<appenddirname>/`. Each write command is appended in RESP format and fsynced. On startup the files are replayed through the normal command path with replication and re-logging suppressed.

### Authentication
New connections start unauthenticated once a password has been set for the `default` user via `ACL SETUSER default ><password>`. Passwords are stored as SHA-256 digests. `AUTH <user> <password>` authenticates the connection.

## Known limitations

- **Not implemented:** `DEL`, `EXISTS`, `EXPIRE`, `TTL`, `DECR`, `PSUBSCRIBE`, `QUIT`, `RESET`, `RPOP`, `BITOP XOR/NOT`, `ZADD` options, multi-member `ZADD`/`ZREM`, and multi-key `BLPOP`.
- Only string keys can be loaded from an RDB file. LZF-compressed strings, multiple databases, and non-string types are not supported.
- `KEYS` returns only keys that came from the RDB file and ignores its pattern argument.
- `PSYNC` always performs a full resynchronization with an empty snapshot, and the replica handshake expects fixed-size replies.
- Writes to sorted sets, bitmaps, and geo indexes are not currently propagated to replicas or logged to the AOF.
- There is no global lock; compound operations rely on the GIL and are not atomic across connections.
- Expiries replayed from the AOF restart their countdown at load time.

## Testing manually

```bash
redis-cli -p 6379 SET greeting hello PX 5000
redis-cli -p 6379 GET greeting
redis-cli -p 6379 XADD events '*' temperature 21
redis-cli -p 6379 GEOADD places 28.9784 41.0082 istanbul
redis-cli -p 6379 GEOSEARCH places FROMLONLAT 29.0 41.0 BYRADIUS 50 km
```