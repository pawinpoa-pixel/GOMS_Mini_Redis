# Micro-Redis

A small Redis server written in Rust with [tokio](https://tokio.rs). It speaks the
real Redis wire protocol (RESP2), so the official `redis-cli` can talk to it.

## What it supports

| Command | Example | Reply |
|---|---|---|
| `PING [message]` | `PING` | `PONG` (or the message back) |
| `SET key value` | `SET name Ada` | `OK` |
| `GET key` | `GET name` | the value, or `(nil)` if the key doesn't exist |
| `EXISTS key [key ...]` | `EXISTS name age` | how many of the keys exist |
| `RPUSH key value [value ...]` | `RPUSH queue a b` | the list's new length |
| `LPUSH key value [value ...]` | `LPUSH queue a b` | the list's new length |
| `BLPOP key [key ...] timeout` | `BLPOP queue 0` | `[key, item]`, or `(nil)` after the timeout |
| `BRPOP key [key ...] timeout` | `BRPOP queue 2.5` | `[key, item]`, or `(nil)` after the timeout |
| `SELECT index` | `SELECT 3` | `OK` |

- **16 databases**, numbered 0 to 15. Every client starts on database 0.
  `SELECT` is only allowed as the **first command** after connecting.
- **SET** only has the plain `SET key value` form. Options like `EX` or `NX` get `ERR syntax error`.
- **LPUSH** adds the values one at a time to the front, so `LPUSH q a b c` gives the list `[c, b, a]`, like Redis.
- **BLPOP / BRPOP** take an item from the front (`BLPOP`) or back (`BRPOP`) of the first
  non-empty list, checking the keys in the order given. If all the lists are empty, the client
  waits until another client pushes to one of the keys.
  - They wait on **at most 5 keys**.
  - The timeout is in seconds and may be a decimal (`0.5`). `0` means wait forever.
- A list that becomes empty is deleted, like in Redis. Using a list command on a string
  (or `GET` on a list) replies with a `WRONGTYPE` error.

Not included, because the assignment doesn't ask for them: saving data to disk (persistence),
other Redis commands, and pipelining as a feature. (Several commands sent at once are still answered in order.)

## Requirements

- [Rust](https://www.rust-lang.org/tools/install) 1.85 or newer (with `cargo`), because the project uses edition 2024
- `redis-cli` to talk to the server. On macOS: `brew install redis`. On Ubuntu: `sudo apt install redis-tools`.

## Running the server

From the project folder:

```bash
cargo run
```

It prints `listening on 127.0.0.1:6379`. To use another port (short form `-p`):

```bash
cargo run -- --port 7000
```

> **Port already in use?** Installing Redis may also have started a real Redis server on
> port 6379. Stop it (`brew services stop redis`) or run Micro-Redis on another port and pass
> the same port to `redis-cli` with `-p`.

## Trying it with redis-cli

Keep the server running in one terminal and open more terminals for the clients.
The examples use the default port, 6379.

### 1. Strings and EXISTS

```text
$ redis-cli
127.0.0.1:6379> PING
PONG
127.0.0.1:6379> SET name Ada
OK
127.0.0.1:6379> GET name
"Ada"
127.0.0.1:6379> GET nobody
(nil)
127.0.0.1:6379> EXISTS name nobody name
(integer) 2
```

### 2. Lists

```text
127.0.0.1:6379> RPUSH queue a b c
(integer) 3
127.0.0.1:6379> LPUSH queue z
(integer) 4
127.0.0.1:6379> BLPOP queue 0
1) "queue"
2) "z"
127.0.0.1:6379> BRPOP queue 0
1) "queue"
2) "c"
127.0.0.1:6379> GET queue
(error) WRONGTYPE Operation against a key holding the wrong kind of value
```

### 3. Blocking: a client waits for a push

**Terminal A** waits on two empty lists:

```text
$ redis-cli BLPOP jobs urgent 0
```

It hangs: nothing has been pushed yet. In **terminal B**:

```text
$ redis-cli RPUSH urgent "fix the bug"
(integer) 1
```

Terminal A wakes up straight away, and the reply names the key that served it:

```text
1) "urgent"
2) "fix the bug"
```

The push replies `1` (the length right after the push), but the item went straight to the
waiting client, so the list is now empty again: `redis-cli EXISTS urgent` replies `0`.

### 4. First come, first served

Start `redis-cli BLPOP line 0` in **terminal A**, then the same command in **terminal B**.
Then, in **terminal C**:

```text
$ redis-cli RPUSH line first second
(integer) 2
```

A (which waited longest) gets `first`, and B gets `second`.

### 5. Timeouts

```text
$ redis-cli BLPOP empty 1.5
(nil)
```

The reply comes after 1.5 seconds.

### 6. A client that gives up leaves the line

Start `redis-cli BLPOP gone 0` in **terminal A** and `redis-cli BLPOP gone 0` in **terminal B**.
Press **Ctrl-C** in terminal A, then in terminal C run `redis-cli RPUSH gone item`.
Terminal B gets the item: the server noticed that A disconnected and removed it from the line.

### 7. Databases and SELECT

Use `-n` to pick a database. redis-cli then sends `SELECT` as the first command, which is
the only time it's allowed:

```text
$ redis-cli -n 3 SET name Grace
OK
$ redis-cli -n 3 GET name
"Grace"
$ redis-cli GET name
"Ada"
```

> **Why not type `SELECT 3` in interactive redis-cli?** When interactive redis-cli starts,
> it sends a command of its own first (`COMMAND DOCS`, to load its help, which this server
> doesn't know). So by the time you type `SELECT`, it's no longer the first command and
> you get `ERR SELECT is only allowed as the first command after connecting`.
> Use `redis-cli -n 3` instead.

### Without redis-cli

Any tool that can send raw bytes works too. This sends `PING` in RESP2 with `nc`:

```bash
printf '*1\r\n$4\r\nPING\r\n' | nc 127.0.0.1 6379
```

## Running the tests

```bash
cargo test
```

| Command | Its single instant |
|---|---|
| `GET`, `SET`, `EXISTS`, `RPUSH`, `LPUSH` | while it holds its database's lock |
| `BLPOP` / `BRPOP` that finds an item | while it holds the lock and takes the item |
| `BLPOP` / `BRPOP` that waits and is served | when a push hands it the item, inside the push's lock |
| `BLPOP` / `BRPOP` that times out | when it takes the lock and leaves the line |
| `SELECT` | changes only that client's own setting, so it needs no lock |

## Project layout

Each file has one job:

| File | Job |
|---|---|
| `src/main.rs` | reads `--port` and starts the server |
| `src/cli.rs` | the command-line flags (clap) |
| `src/server.rs` | accepts clients, one tokio task each, and runs each client's commands in order |
| `src/connection.rs` | reads and writes whole RESP2 frames over one TCP connection |
| `src/parser.rs` | turns bytes into a `Frame`, even when a command arrives in pieces |
| `src/frame.rs` | the RESP2 types (`Frame`) and how to turn them into bytes |
| `src/command.rs` | checks a frame is a valid command (`Command`) |
| `src/execute.rs` | runs a command and builds the reply |
| `src/session.rs` | what the server remembers about one client (its database, whether `SELECT` is allowed) |
| `src/db.rs` | the 16 databases, their locks, the lists and the waiting lines |
