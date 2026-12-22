# print-bmp-time

`print-bmp-time` is a BMP (BGP Monitoring Protocol, RFC 7854) collector that **measures
how long** each BMP peer takes to advertise a target number of prefixes. It waits for a
given number of BMP sessions, starts a clock, and counts advertised prefixes per session
until every session reaches the target. Then it prints a results table with each
session's time and the average, and exits.

Typical use: benchmarking how fast a router streams a full table (Loc-RIB, Adj-RIB-In,
Adj-RIB-Out or mirrored routes) over BMP.

It shares its connection handling, CLI options and common REST endpoints with
[print-bmp](README.print-bmp.md) and [print-bmp-stats](README.print-bmp-stats.md):
connect mode, `--sessions`, pause/resume, clear, reconnect, `TCP_INFO`, `/status`,
`/shutdown` and token auth all work the same way.

## Build

```sh
cargo build --release -p netgauze-bmp-service --example print-bmp-time
# binary: target/release/examples/print-bmp-time
```

## Quick start

```sh
# Wait for 10 sessions, then time each one to 2M advertised prefixes (any RIB view)
print-bmp-time -c 10 -n 2000000

# Time 2M Loc-RIB prefixes per session, with a progress table every 5 s
print-bmp-time -c 10 -n 2000000 --watch rib -i 5

# Connect out instead, and start the clock by hand (press Enter)
print-bmp-time --connect 192.0.2.1:5000 -c 1 -n 1000000 --watch adj-in-post --prompt

# With the REST API, so the run can be watched or stopped remotely
print-bmp-time -c 10 -n 2000000 --api-addr 127.0.0.1 --api-token "$TOKEN"
```

## Command-line options

### Measurement

| Option | Default | Description |
|---|---|---|
| `-c, --connections <N>` | **required** | Number of BMP sessions to wait for before measuring starts. Sessions are counted by distinct *(local IP, remote IP)* pair; see [How sessions are counted](#how-sessions-are-counted). |
| `-n, --prefixes <N>` | **required** | Target number of advertised prefixes per session, on the counter selected by `--watch`. |
| `--watch <COUNTER>` | all RouteMonitoring | Which counter is measured against `--prefixes`. See the table below. |
| `--prompt` | off | Wait for Enter on stdin before starting the clock. Without it, measuring starts automatically once `-c` sessions are connected. |
| `-i, --interval <SECS>` | — | Print a progress table every `SECS` seconds while measuring. Without it, nothing is printed until the results. |

`--watch` values:

| Value | Counts |
|---|---|
| *(omitted)* | Advertised prefixes in **all** RouteMonitoring messages, whatever the peer type |
| `rib` | Advertised prefixes in Loc-RIB RouteMonitoring messages |
| `adj-in-pre` | Adj-RIB-In pre-policy prefixes |
| `adj-in-post` | Adj-RIB-In post-policy prefixes |
| `adj-out-pre` | Adj-RIB-Out pre-policy prefixes |
| `adj-out-post` | Adj-RIB-Out post-policy prefixes |
| `mirror` | RouteMirroring **messages** (one per message) |
| `mir-routes` | Advertised prefixes inside mirrored BGP UPDATEs |

"Advertised prefixes" means the NLRI in the BGP UPDATE plus the NLRI in MP_REACH_NLRI
attributes. Withdrawals are not counted, and End-of-RIB markers carry no prefixes, so
they add nothing.

### Connections, REST API and logging (shared)

| Option | Default | Description |
|---|---|---|
| `-a, --address <IP>` | `0.0.0.0` | Listen address, or source address in connect mode. |
| `-p, --port <PORT>` | listen: `33000`; connect: ephemeral | Listen port, or the first source port in connect mode. Session `s` of target `t` uses `PORT + t * SESSIONS + s`. |
| `--connect <ADDR:PORT>...` | — | Connect mode: dial each BMP speaker instead of listening. |
| `--sessions <N>` | `1` | Parallel sessions per `--connect` target. |
| `--reconnect <SECS>` | — | Redial `SECS` after a close or failed dial. Without it, a closed session stays closed until `/reconnect`. |
| `--close-on-decode-error` | off | Close a session on the first message that fails to decode. By default the bad message is skipped. |
| `--api-addr <IP>` | — | Enable the REST API on this address. |
| `--api-port <PORT>` | `3030` | REST API port. |
| `--api-token <TOKEN>` | — | Require this token on every API request. Falls back to the `BMP_API_TOKEN` environment variable. |
| `--log-level <LEVEL>` | `info` | Tracing log level on stderr: `off`, `error`, `warn`, `info`, `debug`, `trace`. |

See [print-bmp → Command-line options](README.print-bmp.md#command-line-options) for more
detail on these options.

## How a run works

1. **Wait for sessions.** stderr shows `Waiting for N BMP connection(s)...`, then
   `k/N connected` once a second, until `-c` sessions are connected.
2. **Start the clock.** There are two modes:
   - **Automatic** (default): measuring starts as soon as the `-c`th session sends its
     first message.
     - Each session is timed **from its own first BMP message**.
     - Prefixes count from the very start of the session, so a session that connected
       early is not penalised.
   - **`--prompt`:** stderr shows `Press Enter to start measuring...`.
     - All sessions share **one clock** that starts when Enter is pressed.
     - Prefixes received before Enter don't count, which lets you clear BGP sessions or
       trigger a refresh first, then start the clock.
3. **Measure.** The sessions connected at the start are the ones measured. Each one
   records its elapsed time when its count reaches `--prefixes`. With `-i`, a progress
   table is printed to stdout every interval.
4. **Results.** When every measured session has reached the target, the results table is
   printed to stdout and the process exits with code 0.

### Output

The progress table (`-i`) is printed to stdout:

```
=== BMP Timing [12.0s elapsed, 3/10 done] ===
Local            Remote               Prefixes Status
---------------------------------------------------------------
10.0.0.1         10.0.0.2              2000000 done in 9.812s
10.0.0.1         10.0.0.3              1473120 1473120/2000000
```

The results are printed to stdout, sorted fastest first:

```
=== Results (target: 2000000 prefixes) ===
Local            Remote               Prefixes     Time (s)
-----------------------------------------------------------
10.0.0.1         10.0.0.2              2000000        9.812
10.0.0.1         10.0.0.3              2000000       13.402
-----------------------------------------------------------
Average                                               11.607
```

- **`Prefixes`** is the count since measuring started. In automatic mode that is the
  count since the session's first message.
- **`Time (s)`** is `N/A` for a session that never reached the target. That can happen
  after a [shutdown](#post-shutdown).
- **`Average`** covers only the sessions that reached the target.

Only the progress and results tables go to stdout. The waiting and prompt messages,
connection `Event:` lines and tracing logs go to stderr. The `Event:` format is
described in [print-bmp → Event: lines](README.print-bmp.md#event-lines).

### How sessions are counted

Sessions are keyed by **(local IP, remote IP)**, not by TCP connection. This has some
consequences:

- **Same IP pair, one row:** `--sessions N` to one target, or two sessions from the
  same router address, count as **one** connection for `-c` and share one row and one
  counter.
- **Reconnects keep counting:** a session that reconnects during a run continues
  counting into the same row.
- **A dropped session blocks the finish:** a measured session that disconnects and never
  comes back can't reach the target. The run then waits until `POST /shutdown` or Ctrl-C,
  which print the results so far.

## REST API

print-bmp-time has only the common endpoints; it has no endpoints of its own. All
responses are JSON. Errors are `{"error": "..."}` with these status codes:

- `400`: bad input
- `401`: not authenticated
- `404`: no match

The REST API exists only while the process runs, so it is gone once the results are
printed.

**Authentication:** with `--api-token TOKEN` (or `BMP_API_TOKEN`), send
`Authorization: Bearer TOKEN`, or use HTTP Basic auth with the token as the password
(`curl -u x:TOKEN`).

**Compression:** responses of 1 KiB or more are compressed with zstd or gzip when the
client sends `Accept-Encoding` (for example, `curl --compressed`).

| Endpoint | Method | Purpose |
|---|---|---|
| `/status` | GET | Process status, counters and measurement progress |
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
| `/shutdown` | POST | Print the results so far, then shut down cleanly |

Response formats, the `client/<ip>[:<port>]` matching rules and IPv6 bracket syntax are
the same as in [print-bmp → REST API](README.print-bmp.md#rest-api).

> **Pausing does not stop the clock.** `/pause` stops reading the socket, but the
> session's clock keeps running, so its measured time includes the pause. Use it to
> study back-pressure, not during a timing run you care about.

### `GET /status`

This is the same as print-bmp's `/status`, with a print-bmp-time `details` section that
shows the progress of the run:

```json
{
  "status": "running",
  "program": "print-bmp-time",
  "pid": 376369,
  "started_at": "2026-12-18T10:22:04.439856Z",
  "uptime_secs": 15,
  "mode": "listen",
  "listen": "0.0.0.0:33000",
  "api": "127.0.0.1:3030",
  "connections": {"active": 10, "paused": 0, "total": 10, "closed": 0, "connect_failures": 0},
  "messages_received": 4123456,
  "decode_errors": 0,
  "details": {
    "phase": "measuring",
    "active_peers": 10,
    "expected_connections": 10,
    "target_prefixes": 2000000,
    "watch": "rib",
    "peers_measuring": 10,
    "peers_done": 3,
    "elapsed_secs": 12.04
  }
}
```

| `details` field | Meaning |
|---|---|
| `phase` | `waiting_for_connections`, `measuring` or `done`. |
| `active_peers` | Distinct *(local IP, remote IP)* pairs with a live session. |
| `expected_connections` | The `-c` value. |
| `target_prefixes` | The `-n` value. |
| `watch` | The `--watch` value, or `null` for all RouteMonitoring. |
| `peers_measuring` | Sessions being timed. |
| `peers_done` | How many of those have reached the target. |
| `elapsed_secs` | Time since measuring started, or `null` before it starts. |

To poll for completion from a script:

```sh
until [ "$(curl -s -H "$AUTH" $API/status | jq -r .details.phase)" = done ]; do sleep 1; done
```

### `POST /shutdown`

This ends the run early and cleanly. SIGINT (Ctrl-C) and SIGTERM do the same.

1. The results table is printed as
   `=== Results (target: N prefixes), interrupted by shutdown ===`. Sessions that haven't
   reached the target show `N/A`.
2. Every session is closed. The `closed` events on stderr have reason `api_shutdown` or
   `signal`.
3. The process exits with code 0. This also works while it is waiting for Enter at
   `--prompt`.

The response is `202 {"status": "shutting down", "pid": ..., "sessions": N}`. It is POST
only: a GET returns 405.

## Examples

```sh
API=http://127.0.0.1:3030; AUTH="Authorization: Bearer $TOKEN"

curl -H "$AUTH" $API/status | jq .details        # progress of the run
curl -H "$AUTH" $API/sessions
curl -H "$AUTH" $API/tcp_info/client/10.0.0.2      # e.g. check rcv_space / retransmits
curl -X POST -H "$AUTH" $API/shutdown              # stop now, print results so far
```
