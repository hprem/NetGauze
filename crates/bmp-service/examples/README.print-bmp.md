# print-bmp

`print-bmp` is a BMP (BGP Monitoring Protocol, RFC 7854) collector. It decodes every BMP
message it receives and prints it as one line of JSON. It can also:

- accept BMP sessions (listen mode) or dial out to BMP speakers (connect mode)
- keep an in-memory, sequence-numbered record of everything it printed, and serve
  it over a REST API (`--record`)
- pause, resume, clear and redial individual sessions through the REST API
- report per-session state and the kernel's `TCP_INFO` for each socket

See also [print-bmp-stats](README.print-bmp-stats.md), which prints per-RIB counters
instead of messages, and [print-bmp-time](README.print-bmp-time.md), which measures how
long each session takes to advertise N prefixes. Both share print-bmp's connection
handling, CLI options and common REST endpoints.

## Build

```sh
cargo build --release -p netgauze-bmp-service --example print-bmp
# binary: target/release/examples/print-bmp
```

## Quick start

```sh
# Listen on 0.0.0.0:33000, print everything to stdout
print-bmp

# Listen on a specific address/port, with the REST API on 127.0.0.1:3030
print-bmp -a 10.0.0.1 -p 1790 --api-addr 127.0.0.1

# Dial two BMP speakers, 4 sessions each, redial 5 s after any close
print-bmp --connect 192.0.2.1:5000 192.0.2.2:5000 --sessions 4 --reconnect 5

# Record everything for the REST API, keep at most 1M records, don't print
print-bmp --record --max-records 1000000 --quiet \
          --api-addr 0.0.0.0 --api-token "$TOKEN"
```

## Command-line options

### Connections

| Option | Default | Description |
|---|---|---|
| `-a, --address <IP>` | `0.0.0.0` | Listen address. In connect mode, the source address to bind. If it is unspecified, the source address takes the family of each target. |
| `-p, --port <PORT>` | listen: `33000`; connect: ephemeral | Listen port. In connect mode, the **first** source port. Session `s` of target `t` uses `PORT + t * SESSIONS + s`. |
| `--connect <ADDR:PORT>...` | — | Connect mode: dial each BMP speaker instead of listening. Takes one or more targets. IPv6 targets are written `[2001:db8::1]:5000`. |
| `--sessions <N>` | `1` | Number of parallel sessions to open to each `--connect` target. |
| `--reconnect <SECS>` | — | After a session closes, or a dial fails, dial again after `SECS`. **Without it a closed session stays closed** until `/reconnect` is called. |
| `--close-on-decode-error` | off | Close the session on the first message that fails to decode. By default the bad message is reported as an `Err` line and skipped, and the session goes on. The session is always closed when the stream itself can't be followed, such as a bad BMP version or message length. |

### REST API

| Option | Default | Description |
|---|---|---|
| `--api-addr <IP>` | — | Enable the REST API on this address. Omit it to disable the API. |
| `--api-port <PORT>` | `3030` | REST API port. |
| `--api-token <TOKEN>` | — | Require this token on every request (see [Authentication](#authentication)). Falls back to the `BMP_API_TOKEN` environment variable, which keeps the token out of `ps` output. |

### Recording and output

| Option | Default | Description |
|---|---|---|
| `--record` | off | Keep every `Received:` (Ok and Err) and `Event:` record in memory, in arrival order, numbered from 0, for the `/records` API. |
| `--max-records <N>` | unlimited | With `--record`, keep at most `N` records and drop the oldest first. Drops are counted and reported by `/records`, `/records/stats` and `/status`, and a warning is logged the first time. |
| `--quiet` | off | Don't write `Received:` / `Event:` lines to stdout. |
| `--log-level <LEVEL>` | `info` | Level for the tracing logs on **stderr**: `off`, `error`, `warn`, `info`, `debug`, `trace`. |

> **Memory:** records are stored compressed.
>
> - **Compression:** record JSON is appended to a block. Once a block holds 1 MiB, it is
>   compressed with zstd on a background thread, so the BMP sessions never wait on it.
> - **Newest records stay uncompressed:** they are in the open block, so reads of recent
>   records and `wait` long-polls never decompress anything.
> - **Filters scan a small index:** each record also keeps an uncompressed entry of
>   about 20 bytes (connection, peer, type and view), so `/records/filter` decompresses
>   only the blocks that contain a match.
> - **Typical saving:** BMP JSON usually shrinks 10–50×. `/records/stats` and `/status`
>   report the actual sizes under `memory`.
> - **`--max-records`** is still the cap. A block's memory is freed once all of its
>   records have been dropped.

## Output (stdout)

stdout carries only two kinds of lines. Tracing logs go to stderr.

### `Received:` lines

One line per BMP message. `Ok` holds a decoded message; `Err` holds a message that failed
to decode.

```
Received: {"Ok":{"recv_time":"2026-12-21T14:36:53.672217Z","conn":1,"tag":{"local_socket":"127.0.0.1:33000","remote_socket":"127.0.0.1:49866"},"value":{"V3":{"RouteMonitoring":{...}}}}}
Received: {"Err":{"recv_time":"...","conn":1,"tag":{...},"value":{...decode error...}}}
```

With `--record`, each line also carries its record sequence number:

```
Received: {"Ok":{"seq":1,"recv_time":"...","conn":1,"tag":{...},"value":{...}}}
```

| Field | Meaning |
|---|---|
| `seq` | Record sequence number. Present only with `--record`. |
| `recv_time` | Receive time (RFC 3339, UTC, microseconds). |
| `conn` | Connection id: unique per TCP session for the life of the process. A reconnect gets a new id. |
| `tag` | Local and remote socket addresses of the BMP session. |
| `value` | The decoded BMP message, or the decode error. |

### `Event:` lines

One line per connection event:

```
Event: {"conn":1,"type":"connected","local":"127.0.0.1:33000","remote":"127.0.0.1:49866","time":"..."}
Event: {"conn":1,"type":"paused","remote":"127.0.0.1:49866","time":"..."}
Event: {"conn":1,"type":"resumed","remote":"127.0.0.1:49866","time":"..."}
Event: {"conn":1,"type":"closed","by":"peer","reason":"eof","time":"..."}
Event: {"conn":7,"type":"connect_failed","local":"0.0.0.0:0","remote":"192.0.2.1:5000","error":"ECONNREFUSED","time":"..."}
```

With `--record`, `"seq"` is the first field.

| `type` | Extra fields |
|---|---|
| `connected` | `local`, `remote` |
| `closed` | `by` (`peer` or `local`), `reason` (see below) |
| `connect_failed` | `local` (source), `remote` (target), `error` (an errno name such as `ECONNREFUSED`, `ETIMEDOUT`, `EADDRINUSE`, or the error text) |
| `paused` / `resumed` | `remote` |

`closed` reasons:

| `by` | `reason` | Meaning |
|---|---|---|
| `peer` | `eof` | The speaker closed the connection cleanly. |
| `peer` | `eof_mid_message` | The connection closed in the middle of a BMP message. |
| `peer` | errno name, e.g. `ECONNRESET` | A socket error. |
| `local` | `api_clear` | Closed by `/clear`. |
| `local` | `api_shutdown` | Closed by `POST /shutdown`. |
| `local` | `signal` | Closed because the process got SIGINT (Ctrl-C) or SIGTERM. |
| `local` | `decode_error` | The stream could not be followed, or a message failed to decode with `--close-on-decode-error`. |

## Authentication

With `--api-token TOKEN` (or `BMP_API_TOKEN=TOKEN`), **every** endpoint requires one of
these headers:

```sh
curl -H "Authorization: Bearer $TOKEN" http://127.0.0.1:3030/status
curl -u anyuser:$TOKEN               http://127.0.0.1:3030/status   # HTTP Basic, token as the password
```

A missing or wrong token returns `401 {"error":"missing or invalid access token"}` with a
`WWW-Authenticate: Basic` header. Without a token the API is open, so bind
`--api-addr` to a trusted address.

## Compression

Responses of 1 KiB or more are compressed when the client asks for it with
`Accept-Encoding`. **zstd** and **gzip** are supported. When the client accepts both,
the server uses zstd. Clients that don't send the header get plain JSON. BMP JSON
compresses very well, typically 20–50×, so this matters most for large `/records`
pages.

```sh
curl --compressed -H "$AUTH" "$API/records?limit=10000"            # curl picks, decodes
curl -H "Accept-Encoding: zstd" -H "$AUTH" "$API/records" | zstd -d # explicit zstd
```

Python `requests` and `httpx` request and decode gzip automatically. They also decode
zstd when the `zstandard` package is installed.

## REST API

All responses are JSON. Errors are `{"error": "..."}` with these status codes:

- `400`: bad input
- `401`: not authenticated
- `404`: no match
- `409`: recording is off

Endpoints shown as `GET|POST` accept either method.

### Addressing sessions

- **`conn_id/<id>`**: one connection, by the `conn` id from `Event:` / `Received:` lines.
- **`client/<ip>[:<port>]`**: every session whose **remote** end matches. The port is
  optional because one IP can have several sessions.
  - **Listen mode:** the remote port is the speaker's (usually ephemeral) source port.
  - **Connect mode:** the remote port is the target's port.
  - **IPv6 with a port:** the address must be bracketed, `[2001:db8::1]:5000`. Escape the
    brackets for curl: `%5B2001:db8::1%5D:5000`.

### Endpoint summary

| Endpoint | Method | Purpose |
|---|---|---|
| `/status` | GET | Process status and counters |
| `/status/conn_id/<id>` | GET | Status of one connection (running or paused) |
| `/status/client/<ip>[:<port>]` | GET | Status of a client's connections (and its `--connect` slots) |
| `/sessions` | GET | All live sessions |
| `/tcp_info/conn_id/<id>` | GET | Kernel `TCP_INFO` for one connection |
| `/tcp_info/client/<ip>[:<port>]` | GET | `TCP_INFO` for a client's connections |
| `/clear/conn_id/<id>` | GET\|POST | Close a connection |
| `/clear/client/<ip>[:<port>]` | GET\|POST | Close a client's connections |
| `/reconnect/client/<ip>[:<port>]` | GET\|POST | Redial closed `--connect` targets now |
| `/pause/conn_id/<id>` | GET\|POST | Stop reading a connection's socket |
| `/pause/client/<ip>[:<port>]` | GET\|POST | Stop reading a client's sockets |
| `/resume/conn_id/<id>` | GET\|POST | Resume reading |
| `/resume/client/<ip>[:<port>]` | GET\|POST | Resume reading |
| `/shutdown` | POST | Shut the process down cleanly |
| `/records` | GET | Recorded lines (`--record`) |
| `/records/filter` | GET | Recorded lines, filtered (`--record`) |
| `/records/stats` | GET | Record counts by kind and type (`--record`) |
| `/mark` | GET | Current record position (`--record`) |

Everything except the `/records*` and `/mark` endpoints is shared with print-bmp-stats.

### `GET /status`

```json
{
  "status": "running",
  "program": "print-bmp",
  "pid": 376295,
  "started_at": "2026-12-18T10:22:01.669431Z",
  "uptime_secs": 1,
  "mode": "connect",
  "api": "127.0.0.1:3030",
  "connections": {"active": 2, "paused": 0, "total": 3, "closed": 1, "connect_failures": 0},
  "messages_received": 3,
  "decode_errors": 0,
  "targets": ["127.0.0.1:33011"],
  "sessions_per_target": 2,
  "reconnect_secs": null,
  "slots": {"connected": 2, "dialing": 0, "waiting": 0},
  "details": {
    "record": true, "quiet": false, "run": "4bb69d5beea30b24", "max_records": 1000000,
    "records": {"first": 0, "next": 170, "kept": 170, "dropped": 0,
                "memory": {"json_bytes": 81234, "stored_bytes": 1179648, "...": "..."}}
  }
}
```

- **`connections.total`** counts every session that was established. `closed` and
  `connect_failures` are also cumulative.
- **`messages_received`** counts every decoded message across all sessions, live and closed.
- **Mode-specific fields:** listen mode shows `"listen": "<addr:port>"` instead of
  `targets`, `sessions_per_target`, `reconnect_secs` and `slots`.
- **`slots`** (connect mode) counts dial slots by state:
  - `connected`: has a live session.
  - `dialing`: a connect is in progress.
  - `waiting`: closed, waiting for `--reconnect` or `/reconnect`.
- **`details`** describes the recorder. Without `--record` it is just
  `{"record": false, "quiet": ...}`.

### `GET /sessions`

```json
[
  {"conn": 1, "local": "127.0.0.1:43286", "remote": "127.0.0.1:33011",
   "connected_at": "2026-12-18T10:22:01.669888Z", "messages": 1,
   "state": "running", "target": "127.0.0.1:33011", "session": 0}
]
```

| Field | Meaning |
|---|---|
| `state` | `running` or `paused`. |
| `paused_since` | Present while paused. |
| `messages` | Messages decoded on this connection so far. |
| `target`, `session` | Connect mode only: the `--connect` target and its session index. |

### `GET /status/conn_id/<id>` and `GET /status/client/<ip>[:<port>]`

Use these to check whether a connection is paused or running, for example after
`/pause` or `/resume`.

- **`/status/conn_id/<id>`** returns one session object, in the same form as `/sessions`.
  It returns 404 if the connection is not live.
- **`/status/client/...`** returns the matching live sessions and, in connect mode, the
  matching dial slots, so a target that is currently down still shows up:

```json
{
  "client": "127.0.0.1:33074",
  "sessions": [{"conn": 2, "state": "paused", "paused_since": "...", "...": "..."}],
  "slots": [{"target": "127.0.0.1:33074", "session": 0, "state": "connected", "conn": 2}]
}
```

`slots[].state` is `connected` (with `conn`), `dialing` or `waiting`. It returns 404 when
neither a session nor a slot matches.

### `GET /tcp_info/conn_id/<id>` and `GET /tcp_info/client/<ip>[:<port>]`

These return the session object plus the kernel's `TCP_INFO` for the socket. This
requires Linux; on other platforms you get an `"error"` field instead. The client form
returns an array.

```json
{"conn": 1, "local": "...", "remote": "...", "...": "...",
 "tcp_info": {"state": "ESTABLISHED", "snd_mss": 32768, "rcv_mss": 536, "advmss": 65483,
              "pmtu": 65535, "rtt_us": 41, "rttvar_us": 20, "rto_us": 201000,
              "snd_cwnd": 10, "snd_ssthresh": 2147483647, "rcv_space": 65483,
              "retransmits": 0, "total_retrans": 0, "snd_wscale": 7, "rcv_wscale": 7,
              "options": {"timestamps": true, "sack": true, "wscale": true, "ecn": false}}}
```

### `GET|POST /clear/conn_id/<id>` and `/clear/client/<ip>[:<port>]`

These close the matching sessions locally. Each closed session emits a `closed` event
with `by: local` and `reason: api_clear`.

```json
{"cleared": [1, 2], "reconnect": "after 5s"}
```

What happens next is shown in `reconnect`:

| Value | When |
|---|---|
| `after Ns` | Connect mode with `--reconnect N`: the slot redials after N seconds. |
| `on /reconnect only` | Connect mode without `--reconnect`: the slot waits for `/reconnect`. |
| `peer must redial (listen mode)` | Listen mode. |

> **TIME_WAIT:** when you use a fixed source port (`-p` in connect mode), a locally closed
> socket sits in TIME_WAIT. An immediate redial from the same port can then fail with
> `EADDRINUSE`; `--reconnect` retries until it succeeds.

### `GET|POST /reconnect/client/<ip>[:<port>]`

Connect mode only (listen mode returns 400). This redials the matching `--connect`
targets **now**, whether or not `--reconnect` is set.

```json
[
  {"target": "127.0.0.1:33011", "session": 0, "result": "already connected (conn 2)"},
  {"target": "127.0.0.1:33011", "session": 1, "result": "reconnecting"}
]
```

`result` is one of `reconnecting`, `dialing` (a dial is already in progress) or
`already connected (conn N)`.

### `GET|POST /pause/...` and `/resume/...`

- **`/pause`** stops reading the matching sockets. The kernel receive buffer fills and TCP
  flow control pushes back on the speaker, so nothing is lost; the speaker is just slowed
  down.
- **`/resume`** starts reading again. Data the speaker queued while paused arrives in a
  burst.

Each change emits a `paused` or `resumed` event.

```json
[{"conn": 1, "remote": "127.0.0.1:38978", "result": "paused"}]
```

`result` is one of `paused`, `already paused`, `resumed` or `already running`.

### `POST /shutdown`

This shuts the process down cleanly. It is **POST only**: a GET returns 405, so a
browser, link preview or prefetch can't trigger it. Like every endpoint, it requires the
access token when one is set.

```json
{"status": "shutting down", "pid": 1879015, "sessions": 2}
```

The response is `202 Accepted`. If a shutdown is already in progress, `status` is
`already shutting down`. Then:

1. It stops accepting new sessions (listen mode) and stops dialing and redialing
   (connect mode), regardless of `--reconnect`.
2. It closes every live session. Each emits a `closed` event with `by: local` and
   `reason: api_shutdown`.
3. Pending `/records?wait=` long-polls return right away with what they have.
4. The REST API finishes in-flight requests, stdout is flushed, and the process exits
   with code 0. This normally takes a few milliseconds; the waits are capped at 5s for
   sessions and 2s for REST requests.

`/status` reports `"status": "shutting_down"` while this happens.

**Signals:** SIGINT (Ctrl-C) and SIGTERM take the same clean path, with
`reason: signal` on the `closed` events. A second signal exits immediately with code 130.

### Records (`--record`)

Every `Received:` and `Event:` line is also stored as a record. Records keep the same
JSON as the log line, flattened, with `seq`, `recv_time` and `kind` added:

```json
{"seq": 0, "recv_time": "...", "kind": "Event", "conn": 1, "type": "connected",
 "local": "127.0.0.1:33071", "remote": "127.0.0.1:55466"}
{"seq": 1, "recv_time": "...", "kind": "Received",
 "Ok": {"conn": 1, "tag": {...}, "value": {"V3": {"Initiation": {...}}}}}
```

- **`seq`** starts at 0 and increases by 1 per record, in arrival order across all
  sessions. It matches the `seq` on the stdout line.
- **`run`** is a random id that is unique to each print-bmp process. If `run` changes
  between two calls, print-bmp was restarted and the `seq` numbers start over.

Without `--record`, the record endpoints return `409`.

#### `GET /records[?since=<seq>&limit=<n>&wait=<secs>]`

```json
{"run": "4bb69d5beea30b24", "first": 0, "next": 3, "dropped": 0, "records": [...]}
```

| Field / param | Meaning |
|---|---|
| `since` | Return records with `seq >= since`. **Pass back the previous response's `next`** (or `/mark`'s `next`) to continue without gaps. Defaults to the oldest kept record. |
| `limit` | Maximum number of records to return. Default `10000`. |
| `wait` | Long-poll: if nothing new is available, hold the request until a record arrives or `wait` seconds pass. Fractions are allowed. Returns as soon as a record arrives. |
| `first` | Oldest `seq` still in memory. |
| `next` | The `since` value for the next call: one after the last record returned, or past everything scanned. |
| `dropped` | Records dropped so far because of `--max-records`. |
| `missed` | Present only when `since < first`: how many of the requested records had already been dropped. |

Filter keys are rejected with 400 here; use `/records/filter` for those.

#### `GET /records/filter?<key>=<val>[&<key>=<val>...][&since=..&limit=..&wait=..]`

These return records that match **all** the given filters. Same parameters and response
as `/records`. With `wait`, the request waits for a *matching* record.

| Key | Values |
|---|---|
| `record_type` | Record kind: `ok`, `err` or `event`. Or a BMP message type: `initiation`, `termination`, `peer_up`, `peer_down`, `route_monitoring`, `route_mirroring`, `statistics`, `experimental`. Or `decode_error`. Or an event type: `connected`, `closed`, `connect_failed`, `paused`, `resumed`. |
| `conn` | Connection id. |
| `client` | BMP speaker `<ip>[:<port>]` (remote end of the session). |
| `peer` | BGP peer IP from the BMP per-peer header. IPv4 peers encoded as IPv4-compatible IPv6, which Loc-RIB headers do, match their IPv4 form. |
| `view` | `loc-rib`, `adj-rib-in-pre`, `adj-rib-in-post`, `adj-rib-out-pre`, `adj-rib-out-post`, from the per-peer header's peer type and flags. |

`peer` and `view` match only messages that have a per-peer header: route monitoring,
route mirroring, peer up/down and statistics.

```sh
curl -H "$AUTH" "$API/records/filter?view=loc-rib&client=10.0.0.1&since=42&wait=5"
curl -H "$AUTH" "$API/records/filter?record_type=peer_down&peer=192.0.2.1"
curl -H "$AUTH" "$API/records/filter?conn=3&record_type=event"
```

#### `GET /records/stats`

Counts per record kind and per type. `total` counts everything recorded since start;
`kept` counts what is still in memory; `dropped = total - kept`.

```json
{
  "run": "1422369726c7dac6", "first": 150, "next": 170, "kept": 20, "dropped": 150,
  "max_records": 20,
  "by_kind": {"event": {"total": 3, "kept": 0, "dropped": 3},
              "ok":    {"total": 167, "kept": 20, "dropped": 147}},
  "by_type": {"connected": {...}, "initiation": {...}, "paused": {...},
              "resumed": {...}, "route_monitoring": {"total": 166, "kept": 20, "dropped": 146}},
  "memory": {"json_bytes": 14169288, "stored_bytes": 1389164, "index_bytes": 745472,
             "ratio": 6.6, "blocks": {"open": 1, "uncompressed": 0, "compressed": 13}}
}
```

| `memory` field | Meaning |
|---|---|
| `json_bytes` | Size of the kept blocks' record JSON before compression. |
| `stored_bytes` | Memory actually used by the blocks, including the open block's 1 MiB buffer. |
| `index_bytes` | Memory used by the per-record index. |
| `ratio` | `json_bytes / (stored_bytes + index_bytes)`. It starts low, because the open block and index are a fixed overhead, and grows with volume. |
| `blocks` | `open`: being filled (at most 1); `uncompressed`: sealed and waiting for compression, or not worth compressing; `compressed`: zstd. |

#### `GET /mark`

Returns the current position without fetching any records:

```json
{"run": "4bb69d5beea30b24", "next": 23}
```

Typical test pattern: call `/mark`, trigger something on the router, then call
`/records/filter?...&since=<next>&wait=<secs>` to wait for the resulting messages.

```sh
NEXT=$(curl -s -H "$AUTH" $API/mark | jq .next)
# ... clear a BGP session on the router ...
curl -s -H "$AUTH" "$API/records/filter?record_type=peer_down&since=$NEXT&wait=30"
```

## Examples

```sh
API=http://127.0.0.1:3030; AUTH="Authorization: Bearer $TOKEN"

curl -H "$AUTH" $API/status
curl -H "$AUTH" $API/sessions
curl -H "$AUTH" $API/tcp_info/client/192.0.2.1
curl -X POST -H "$AUTH" $API/pause/client/192.0.2.1:5000
curl -H "$AUTH" $API/status/client/192.0.2.1:5000
curl -X POST -H "$AUTH" $API/resume/conn_id/3
curl -X POST -H "$AUTH" $API/clear/conn_id/3
curl -X POST -H "$AUTH" $API/reconnect/client/192.0.2.1
curl -H "$AUTH" "$API/records?since=0&limit=100"
curl -H "$AUTH" $API/records/stats
curl -X POST -H "$AUTH" $API/shutdown
```
