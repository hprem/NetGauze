# print-bmp-stats

`print-bmp-stats` is a BMP (BGP Monitoring Protocol, RFC 7854) collector that **counts**
instead of printing messages. Every `--interval` seconds it prints a table of
per-session counters: message types, RouteMonitoring updates and prefixes per RIB view,
and route mirroring. The same counters are available over a REST API.

It is built for scale, such as 10 BMP sessions each streaming millions of routes. Each
session is decoded on its own task, and the counters are updated under a short,
uncontended lock.

It shares its connection handling, CLI options and common REST endpoints with
[print-bmp](README.print-bmp.md) and [print-bmp-time](README.print-bmp-time.md): connect mode, `--sessions`, pause/resume, clear,
reconnect, `TCP_INFO`, `/status` and token auth all work the same way. This page
describes the shared parts briefly and refers to the print-bmp page for the full detail.

## Build

```sh
cargo build --release -p netgauze-bmp-service --example print-bmp-stats
# binary: target/release/examples/print-bmp-stats
```

## Quick start

```sh
# Listen on 0.0.0.0:33000, print the stats table every 10 s
print-bmp-stats

# Print every 5 s, REST API on 127.0.0.1:3030
print-bmp-stats -i 5 --api-addr 127.0.0.1

# Dial a speaker instead of listening
print-bmp-stats --connect 192.0.2.1:5000 --reconnect 5

# Exit as soon as any peer has received 2M Loc-RIB or Adj-RIB-In post-policy prefixes
print-bmp-stats --watch rib-routes,adj-in-post-routes --count 2000000
```

## Command-line options

### Stats

| Option | Default | Description |
|---|---|---|
| `-i, --interval <SECS>` | `10` | Seconds between stats table prints. |
| `--watch <COUNTER,...>` | — | Counter(s) to watch, comma-separated. The program **exits** when any active peer reaches `--count` on any watched counter. Requires `--count`. |
| `--count <N>` | — | Exit threshold for `--watch`. It is checked each time the table is printed. |

`--watch` counters:

| Counter | Counts |
|---|---|
| `rib` / `rib-routes` | Loc-RIB RouteMonitoring messages / prefixes |
| `adj-in-pre` / `adj-in-pre-routes` | Adj-RIB-In pre-policy messages / prefixes |
| `adj-in-post` / `adj-in-post-routes` | Adj-RIB-In post-policy messages / prefixes |
| `adj-out-pre` / `adj-out-pre-routes` | Adj-RIB-Out pre-policy messages / prefixes |
| `adj-out-post` / `adj-out-post-routes` | Adj-RIB-Out post-policy messages / prefixes |
| `mirror` | RouteMirroring messages |
| `mir-routes` | Prefixes inside mirrored BGP UPDATEs |

### Connections, REST API and logging (shared with print-bmp)

| Option | Default | Description |
|---|---|---|
| `-a, --address <IP>` | `0.0.0.0` | Listen address, or source address in connect mode. |
| `-p, --port <PORT>` | listen: `33000`; connect: ephemeral | Listen port, or the first source port in connect mode. Session `s` of target `t` uses `PORT + t * SESSIONS + s`. |
| `--connect <ADDR:PORT>...` | — | Connect mode: dial each BMP speaker instead of listening. |
| `--sessions <N>` | `1` | Parallel sessions per `--connect` target. |
| `--reconnect <SECS>` | — | Redial `SECS` after a close or failed dial. Without it, a closed session stays closed until `/reconnect`. |
| `--close-on-decode-error` | off | Close a session on the first message that fails to decode. By default the error is counted and the session goes on. |
| `--api-addr <IP>` | — | Enable the REST API on this address. |
| `--api-port <PORT>` | `3030` | REST API port. |
| `--api-token <TOKEN>` | — | Require this token on every API request. Falls back to the `BMP_API_TOKEN` environment variable. |
| `--log-level <LEVEL>` | `info` | Tracing log level on stderr: `off`, `error`, `warn`, `info`, `debug`, `trace`. |

See [print-bmp → Command-line options](README.print-bmp.md#command-line-options) for more
detail on these options.

`--record`, `--max-records` and `--quiet` are print-bmp only.

## Output

- **stdout:** only the stats table.
- **stderr:** connection `Event:` lines (connected, closed, connect_failed, paused,
  resumed) and tracing logs. The event format is the same as
  [print-bmp's](README.print-bmp.md#event-lines).

### Stats table

```
=== BMP Stats ===
                                                     RouteMonitoring                                             Mirroring
Local     Remote     Init Term PeerUp PeerDn   RIB Adj-InPre Adj-InPost Adj-OutPre Adj-OutPost   Adv  Wdrn  EoR StatsRpt Updates Routes
---------------------------------------------------------------------------------------------------------------------------------------
10.0.0.1  10.0.0.2      1    0    100      0  2000      2000       2000       2000        2000  10000    0  501        0       0      0
```

There is one row per **active** BMP session, keyed by *(local IP, remote IP)*. If no
session is active, it prints `=== BMP Stats (no active peers) ===`.

| Column | Counts |
|---|---|
| `Init` / `Term` | Initiation / Termination messages |
| `PeerUp` / `PeerDn` | Peer Up / Peer Down notifications |
| `RIB` | Loc-RIB RouteMonitoring messages (peer type Loc-RIB) |
| `Adj-InPre` | Adj-RIB-In pre-policy RouteMonitoring messages (O=0, L=0) |
| `Adj-InPost` | Adj-RIB-In post-policy (O=0, L=1) |
| `Adj-OutPre` | Adj-RIB-Out pre-policy (O=1, L=0) |
| `Adj-OutPost` | Adj-RIB-Out post-policy (O=1, L=1) |
| `Adv` / `Wdrn` | Prefixes advertised / withdrawn across all RouteMonitoring UPDATEs, including MP_REACH / MP_UNREACH NLRI |
| `EoR` | End-of-RIB markers |
| `StatsRpt` | Statistics Report messages |
| Mirroring `Updates` | RouteMirroring messages |
| Mirroring `Routes` | Prefixes inside mirrored BGP UPDATEs |

Counting rules:

- **End-of-RIB markers** are counted only in `EoR`. They are *not* counted in the
  RIB / Adj-RIB message columns or in `Adv`, so a dump of N routes shows exactly N.
- **PeerUp / PeerDown** are counted only in their own columns.
- **Several sessions with the same IP pair are merged.** Counters are keyed by *(local
  IP, remote IP)*, so sessions with the same IP pair share one row. That happens with
  `--sessions N` to one target, or when a speaker reconnects. Counters also survive a
  reconnect of the same pair.

## REST API

All responses are JSON. Errors are `{"error": "..."}` with these status codes:

- `400`: bad input
- `401`: not authenticated
- `404`: no match

### Authentication

With `--api-token TOKEN` (or `BMP_API_TOKEN`), every endpoint requires a token, given in
either form:

```sh
curl -H "Authorization: Bearer $TOKEN" http://127.0.0.1:3030/locrib
curl -u anyuser:$TOKEN               http://127.0.0.1:3030/locrib
```

### Compression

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

### Endpoint summary

| Endpoint | Method | Purpose |
|---|---|---|
| `/locrib` | GET | Loc-RIB counters per active session |
| `/adj-rib-in-pre` | GET | Adj-RIB-In pre-policy counters |
| `/adj-rib-in-post` | GET | Adj-RIB-In post-policy counters |
| `/adj-rib-out-pre` | GET | Adj-RIB-Out pre-policy counters |
| `/adj-rib-out-post` | GET | Adj-RIB-Out post-policy counters |
| `/mirror` | GET | Route mirroring counters |
| `/status` | GET | Process status and counters |
| `/status/conn_id/<id>` | GET | Status of one connection (running or paused) |
| `/status/client/<ip>[:<port>]` | GET | Status of a client's connections and `--connect` slots |
| `/sessions` | GET | All live sessions |
| `/tcp_info/conn_id/<id>` | GET | Kernel `TCP_INFO` for a connection |
| `/tcp_info/client/<ip>[:<port>]` | GET | `TCP_INFO` for a client's connections |
| `/clear/conn_id/<id>` | GET\|POST | Close a connection |
| `/clear/client/<ip>[:<port>]` | GET\|POST | Close a client's connections |
| `/reconnect/client/<ip>[:<port>]` | GET\|POST | Redial closed `--connect` targets now |
| `/pause/conn_id/<id>` | GET\|POST | Stop reading a connection's socket |
| `/pause/client/<ip>[:<port>]` | GET\|POST | Stop reading a client's sockets |
| `/resume/conn_id/<id>` | GET\|POST | Resume reading |
| `/resume/client/<ip>[:<port>]` | GET\|POST | Resume reading |
| `/shutdown` | POST | Print a final stats table, then shut down cleanly |

The six counter endpoints are specific to print-bmp-stats. All the others are shared with
print-bmp and documented in full in
[print-bmp → REST API](README.print-bmp.md#rest-api). That page covers the response
formats, the `client/<ip>[:<port>]` matching rules, IPv6 bracket syntax, and the
`/clear` reconnect behaviour.

### RIB counters: `/locrib`, `/adj-rib-in-pre`, `/adj-rib-in-post`, `/adj-rib-out-pre`, `/adj-rib-out-post`

Each returns one entry per **active** BMP session, sorted by (local IP, remote IP):

```json
[
  {"local_ip": "10.0.0.1", "remote_ip": "10.0.0.2", "updates": 2000, "prefixes": 2000},
  {"local_ip": "10.0.0.1", "remote_ip": "10.0.0.3", "updates": 1500, "prefixes": 3000}
]
```

| Field | Meaning |
|---|---|
| `updates` | RouteMonitoring messages for this view, excluding End-of-RIB markers. It is the same number as the matching table column. |
| `prefixes` | Advertised prefixes (NLRI and MP_REACH NLRI) in those messages. |

### `GET /mirror`

```json
[{"local_ip": "10.0.0.1", "remote_ip": "10.0.0.2", "updates": 120, "routes": 480}]
```

`updates` is the number of RouteMirroring messages; `routes` is the number of prefixes in
the mirrored BGP UPDATEs.

### `POST /shutdown`

This shuts down cleanly, and so do SIGINT (Ctrl-C) and SIGTERM:

1. It prints a final table, `=== BMP Stats (final, shutting down) ===`, to stdout. The
   final table lists **every** peer seen, not just the active ones, because the
   sessions are closing at that point.
2. It closes every session. The `closed` events, on stderr, have reason `api_shutdown`
   or `signal`.
3. It exits with code 0.

The response is `202 {"status": "shutting down", "pid": ..., "sessions": N}`. It is POST
only: a GET returns 405. See
[print-bmp → POST /shutdown](README.print-bmp.md#post-shutdown) for the details.

### `GET /status`

This is the same as print-bmp's `/status`, with a print-bmp-stats `details` section:

```json
{
  "status": "running",
  "program": "print-bmp-stats",
  "pid": 376332,
  "started_at": "2026-12-18T10:22:03.053398Z",
  "uptime_secs": 42,
  "mode": "listen",
  "listen": "0.0.0.0:33000",
  "api": "127.0.0.1:3030",
  "connections": {"active": 10, "paused": 0, "total": 10, "closed": 0, "connect_failures": 0},
  "messages_received": 12000345,
  "decode_errors": 0,
  "details": {
    "active_peers": 10,
    "peers_tracked": 10,
    "interval_secs": 10,
    "watch": ["rib-routes"],
    "count": 2000000
  }
}
```

| Field | Meaning |
|---|---|
| `details.active_peers` | Distinct *(local IP, remote IP)* pairs with a live session. These are the rows in the table. |
| `details.peers_tracked` | Pairs that have counters, including ones whose session has closed. |
| `details.watch` / `details.count` | The `--watch` / `--count` settings. `watch` is `[]` and `count` is `null` when they are not set. |

## Examples

```sh
API=http://127.0.0.1:3030; AUTH="Authorization: Bearer $TOKEN"

# Counters
curl -H "$AUTH" $API/locrib
curl -H "$AUTH" $API/adj-rib-in-post
curl -H "$AUTH" $API/mirror

# Sum Loc-RIB prefixes across all sessions
curl -s -H "$AUTH" $API/locrib | jq '[.[].prefixes] | add'

# Session control
curl -H "$AUTH" $API/status
curl -H "$AUTH" $API/sessions
curl -X POST -H "$AUTH" $API/pause/client/10.0.0.2
curl -H "$AUTH" $API/status/client/10.0.0.2
curl -X POST -H "$AUTH" $API/resume/client/10.0.0.2
curl -H "$AUTH" $API/tcp_info/client/10.0.0.2
curl -X POST -H "$AUTH" $API/shutdown     # final table, then exit
```
