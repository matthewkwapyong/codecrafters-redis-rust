# redis-rs

A Redis-compatible server implemented from scratch in Rust over TCP using Tokio (`tokio::net`) for the CodeCrafters "Build Your Own Redis" challenge. It implements a streaming RESP2 command decoder, concurrent in-memory data structures via `DashMap`, blocking list and stream operations, optimistic transactions, pub/sub with live delivery, master-replica replication, RDB/AOF persistence, and SHA-256 ACL authentication.

## Architecture & Project Structure

```text
.
├── Cargo.toml               # Crate manifest (tokio, dashmap, bytes, resp, anyhow)
├── your_program.sh          # CodeCrafters build/run launcher script
└── src/
    ├── main.rs              # Startup lifecycle, TCP listener, request loop, RESP2 decoding,
    │                        # command execution, pub/sub, replication, AOF, and ACL/SHA-256
    ├── command.rs           # Command enum and RESP-to-Command parser (Command::extract_command)
    └── rdb.rs               # RDB binary snapshot loader (rdb::load_rdb)
```

*(Internal state is organized into module-level `LazyLock` / `OnceLock` statics inside `src/main.rs`: `STORE`, `LIST`, `STREAM`, `NOTIFY`, `STREAM_NOTIFY`, `KEY_VERSIONS`, `CHANNELS`, `USERS`, `REPLICAS`, `AOF_FILE`, replication offsets, and CLI configuration.)*

## Request Flow

1. **Startup (`main` in `src/main.rs`):** Parses CLI flags (`--port`, `--replicaof`, `--dir`, `--dbfilename`, and `--append*`). If `--appendonly yes` is set, initializes `<dir>/<appenddirname>/<appendfilename>.manifest`, replays the active `type i` AOF file (`replay_aof`), and opens it for appending. Loads the RDB snapshot via `rdb::load_rdb(&dir, &dbfilename, &STORE)`, binds `127.0.0.1:<port>`, spawns `connect_to_master` if running as a replica, and spawns a `handle_connection` task per accepted TCP socket.
2. **Multiplexed Framing (`handle_connection` & `decode_resp_command`):** Each connection loops on `tokio::select!`, reading incoming TCP bytes into a `BytesMut` buffer while simultaneously draining outbound pub/sub frames from a per-connection `mpsc::unbounded_channel`. `decode_resp_command` incrementally parses complete RESP2 arrays of bulk strings, handling partial reads and pipelined commands in a loop (falling back to `Value::BufBulk` for non-UTF-8 payloads).
3. **Dispatch & Guards (`handle_connection`):** Extracts the raw command name before calling `Command::extract_command` and enforces:
   - **Auth check:** If `authenticated_user` is `None`, rejects any command other than `AUTH` (case-insensitive) with `-NOAUTH Authentication required.`.
   - **Pub/Sub mode:** While `subscribed_channels` is non-empty, restricts commands to `SUBSCRIBE`, `UNSUBSCRIBE`, `PSUBSCRIBE`, `PUNSUBSCRIBE`, `PING`, `QUIT`, and `RESET`, returning `-ERR Can't execute '<cmd>': ...` for anything else.
   - **Per-connection & Transaction handling:** Intercepts `PING` (in subscribed mode), `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH`, `PSYNC`, `SUBSCRIBE`, `UNSUBSCRIBE`, `AUTH`, and `ACL WHOAMI`. Inside `MULTI`, remaining commands are pushed onto the connection's `queue` and return `+QUEUED`.
4. **Execution, Persistence & Replication (`execute_command`):** Runs the matched command against the global `DashMap` stores, bumps `KEY_VERSIONS` on mutations, encodes the RESP2 reply with `resp::encode`, and for commands matching `is_write_command` appends the raw RESP frame to the AOF (`append_to_aof`) and forwards it to connected replicas (`propagate`).

## Supported Commands

All 31 commands handled across `handle_connection` and `execute_command` in `src/main.rs`:

| Category | Commands |
| --- | --- |
| **Server & Generic** | `PING` (normal & subscribed mode), `ECHO`, `CONFIG` (`GET`), `TYPE`, `KEYS` (`*`) |
| **Strings** | `SET` (`EX`, `PX`), `GET`, `INCR` |
| **Lists** | `RPUSH`, `LPUSH`, `LRANGE`, `LLEN`, `LPOP` (with optional count), `BLPOP` |
| **Streams** | `XADD` (`*`, `ms-*`, explicit ID), `XRANGE` (`-`, `+`, bounds), `XREAD` (`BLOCK`, `STREAMS`, `$`) |
| **Pub/Sub** | `SUBSCRIBE`, `PUBLISH`, `UNSUBSCRIBE` |
| **Transactions** | `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH` |
| **Replication** | `INFO`, `REPLCONF`, `PSYNC`, `WAIT` |
| **ACL & Auth** | `ACL` (`WHOAMI`, `GETUSER`, `SETUSER`), `AUTH` |

## Key Technical Highlights

- **Per-Connection Auth & Self-Contained SHA-256 ACLs:** Each connection initializes `authenticated_user: Option<String>` from the `default` user's `nopass` flag at connect time—so existing sessions stay authenticated after a password is set while new connections require `AUTH`. `ACL SETUSER` hashes passwords with an inline `sha256_hex` implementation (no extra crypto crate required), clears `nopass`, and stores lowercase hex digests in the global `USERS` `DashMap`.
- **Concurrent Shared State & Pub/Sub Delivery:** Core data stores use `DashMap` for lock-sharded concurrent access across Tokio tasks. `CHANNELS` maps each channel name to a `HashMap<u64, UnboundedSender<Vec<u8>>>` keyed by an atomic `client_id`; `PUBLISH` encodes `["message", channel, payload]` once and fans it out over each subscriber's channel, while `handle_connection` delivers frames live via `tokio::select!` and cleans up subscriptions on disconnect.
- **Master-Replica Synchronization:** Masters answer `PSYNC` with `+FULLRESYNC <replid> 0` and an embedded empty RDB snapshot (`EMPTY_RDB`), split the socket to monitor `REPLCONF ACK <offset>` frames via `ACK_NOTIFY`, track `MASTER_OFFSET`, propagate `is_write_command` frames (`SET`, `RPUSH`, `LPUSH`, `LPOP`, `BLPOP`, `XADD`, `INCR`), and coordinate `WAIT` using `REPLCONF GETACK *`. Replicas run the full handshake (`PING` -> `REPLCONF listening-port` -> `REPLCONF capa psync2` -> `PSYNC ? -1` -> RDB skip -> propagated command loop with `GETACK` replies) in `connect_to_master`.
- **RDB Snapshot Loading & AOF Persistence:**
  - Startup invokes `rdb::load_rdb(&dir, &dbfilename, &STORE)` to populate the string keyspace.
  - When `--appendonly yes` is set, `main()` reads or creates `<appendfilename>.manifest` inside `<dir>/<appenddirname>`, parses the active `type i` incremental filename (`parse_incr_aof_from_manifest`), replays every RESP command sequentially until EOF (`replay_aof`), and opens the file in append mode; `append_to_aof` writes raw command frames and calls `file.sync_all()` when `--appendfsync always`.
- **Blocking Waiters & Optimistic Locking:** `BLPOP` and `XREAD BLOCK` perform a fast-path check and then await per-key `tokio::sync::Notify` signals (with optional `tokio::time::timeout`). `WATCH` records per-key counters from `KEY_VERSIONS`; any mutation (including TTL expiration) calls `bump_version`, causing `EXEC` to abort and return a null array (`*-1\r\n`).
- **Active TTL Expiration:** `SET ... EX/PX` spawns a Tokio task that sleeps for the requested duration, removes the key from `STORE`, and bumps its version counter.

## CLI Flags & Configuration

Parsed in `main()` in `src/main.rs`:

| Flag | Default | Description |
| --- | --- | --- |
| `--port` | `6379` | TCP port the server listens on (`127.0.0.1`) |
| `--replicaof` | unset (master role) | Master address as `"<host> <port>"` to start in replica role |
| `--dir` | current working directory | Working directory for RDB and AOF files |
| `--dbfilename` | `""` | RDB snapshot filename inside `--dir` to load on startup |
| `--appendonly` | `"no"` | Enables AOF persistence and startup replay when `"yes"` |
| `--appenddirname` | `"appendonlydir"` | Subdirectory under `--dir` for AOF files and manifest |
| `--appendfilename` | `"appendonly.aof"` | Base filename used for `.manifest` and `.1.incr.aof` |
| `--appendfsync` | `"everysec"` | AOF fsync policy (`sync_all()` runs per write when `"always"`) |

## Getting Started

Requires a Rust toolchain with Cargo.

```bash
# Type-check / build in debug mode
cargo build

# Run the server on default port 6379
cargo run

# Run via the launcher script with persistence enabled
./your_program.sh --port 6379 --dir /tmp/redis-data --appendonly yes --appendfsync always
```

## Example `redis-cli` Sessions

**Strings, TTL, and Optimistic Transactions:**

```text
$ redis-cli
127.0.0.1:6379> SET counter 10
OK
127.0.0.1:6379> WATCH counter
OK
127.0.0.1:6379> MULTI
OK
127.0.0.1:6379> INCR counter
QUEUED
127.0.0.1:6379> SET temp hello EX 60
QUEUED
127.0.0.1:6379> EXEC
1) (integer) 11
2) OK
```

**Streams & Pub/Sub:**

```text
$ redis-cli
127.0.0.1:6379> XADD events * sensor s1 temp 22.5
"1734715200000-0"
127.0.0.1:6379> XRANGE events - +
1) 1) "1734715200000-0"
   2) 1) "sensor"
      2) "s1"
      3) "temp"
      4) "22.5"

# Client 1
127.0.0.1:6379> SUBSCRIBE news
1) "subscribe"
2) "news"
3) (integer) 1

# Client 2
127.0.0.1:6379> PUBLISH news "hello"
(integer) 1
```

**ACL & Authentication:**

```text
# Client 1 (already connected while default has nopass)
127.0.0.1:6379> ACL SETUSER default >mypassword
OK
127.0.0.1:6379> ACL GETUSER default
1) "flags"
2) (empty array)
3) "passwords"
4) 1) "89e01536ac207279409d4de1e5253e01f4a1769e696db0d6062ca9b8f56767c8"
127.0.0.1:6379> ACL WHOAMI
"default"

# Client 2 (new connection)
127.0.0.1:6379> PING
(error) NOAUTH Authentication required.
127.0.0.1:6379> AUTH default mypassword
OK
127.0.0.1:6379> PING
PONG
```

**AOF Persistence Across Restarts:**

```bash
./your_program.sh --dir /tmp/redis-data --appendonly yes --appendfsync always

# In another terminal:
$ redis-cli SET session:1 active
OK

# After restarting the server with the same flags:
$ redis-cli GET session:1
"active"
```

## Limitations / Scope

- **In-memory single-process store:** Strings (`STORE`), lists (`LIST`), and streams (`STREAM`) live in separate `DashMap`s. Only string keys support TTLs (`EX`/`PX`). Setting a TTL spawns a `sleep` task rather than tracking per-key expiry timestamps, so overwriting a key with a new `SET` does not cancel an earlier expiration task.
- **Command & argument subset:**
  - `KEYS` only supports the `*` pattern and only scans `STORE` (string keys). `TYPE` checks `STORE`, `LIST`, and `STREAM`.
  - `SUBSCRIBE` reads a single channel argument per call; `UNSUBSCRIBE` supports multiple channels (or zero arguments to unsubscribe from all). `PSUBSCRIBE`, `PUNSUBSCRIBE`, `QUIT`, and `RESET` are allowlisted in subscribed mode without command handlers.
  - `ACL` implements `WHOAMI`, `GETUSER`, and `SETUSER <user> ><password>`.
  - `CONFIG` handles the six configured keys (`dir`, `dbfilename`, `appendonly`, `appenddirname`, `appendfilename`, `appendfsync`).
- **Blocking & transaction nuances:**
  - When no item is immediately available, `BLPOP` and `XREAD BLOCK` only await notifications on the first requested key/stream (`keys[0]` / `resolved[0].0`).
  - Commands executed inside `MULTI`/`EXEC` invoke `execute_command` directly and bypass `append_to_aof` and `propagate`.
- **Persistence & replication scope:**
  - `append_to_aof` only calls `sync_all()` when `--appendfsync always`; there is no background timer for `everysec`, and no AOF rewriting/compaction.
  - `INFO` returns a hardcoded `master_repl_offset:0` rather than reading `MASTER_OFFSET`.
  - `AUTH` allows requests through the `NOAUTH` gate even if `extract_command` rejects malformed arguments.
  - On startup, `main()` runs `rdb::load_rdb` *after* `replay_aof`, so any overlapping string keys in an RDB file will overwrite values replayed from the AOF.
