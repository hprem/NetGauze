// Copyright (C) 2022-present The NetGauze Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or
// implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Connection handling and REST API shared by the print-bmp* examples.
//!
//! Each example includes this with `#[path = "common/mod.rs"] mod common;`,
//! flattens [`CommonArgs`] into its CLI, implements [`Handler`] for its own
//! per-message work, and calls [`start`].
//!
//! Common REST endpoints (identical in every example):
//!   GET       /status
//!   GET       /sessions
//!   GET       /tcp_info/client/<ip>[:<port>]
//!   GET       /tcp_info/conn_id/<id>
//!   GET|POST  /clear/client/<ip>[:<port>]
//!   GET|POST  /clear/conn_id/<id>
//!   GET|POST  /reconnect/client/<ip>[:<port>]
//!   GET       /status/conn_id/<id>
//!   GET       /status/client/<ip>[:<port>]
//!   GET|POST  /pause/conn_id/<id>
//!   GET|POST  /pause/client/<ip>[:<port>]
//!   GET|POST  /resume/conn_id/<id>
//!   GET|POST  /resume/client/<ip>[:<port>]
//!   POST      /shutdown
//!
//! POST /shutdown, SIGINT (Ctrl-C) and SIGTERM all shut down cleanly: stop
//! accepting/dialing, close every session (emitting `closed` events), then
//! return from [`Server::wait`]. A second signal exits immediately.
//!
//! With --api-token (or the BMP_API_TOKEN environment variable) every
//! endpoint requires `Authorization: Bearer <token>`, or HTTP Basic auth with
//! the token as the password (any username).
//!
//! Responses of 1 KiB or more are compressed when the client asks for it
//! with `Accept-Encoding: zstd` or `gzip`.

#![allow(dead_code)]

use std::collections::HashMap;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::extract::{Path, Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::StreamExt;
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::{Notify, oneshot, watch};
use tokio::task::JoinHandle;
use tokio_util::bytes::BytesMut;
use tokio_util::codec::{Decoder, Framed};
use tokio_util::sync::CancellationToken;
use tower_http::compression::CompressionLayer;
use tower_http::compression::predicate::{DefaultPredicate, Predicate, SizeAbove};
use tracing::level_filters::LevelFilter;

use netgauze_bmp_pkt::BmpMessage;
use netgauze_bmp_pkt::codec::{BmpCodec, BmpCodecDecoderError};
use netgauze_bmp_pkt::wire::deserializer::BmpMessageParsingError;
use netgauze_bmp_service::AddrInfo;

#[cfg(unix)]
use std::os::fd::{AsRawFd, RawFd};

pub type BoxError = Box<dyn std::error::Error + Send + Sync + 'static>;

const DEFAULT_LISTEN_PORT: u16 = 33000;

/// How long a shutdown waits for sessions to close, and then for in-flight
/// REST requests (e.g. long-polls) to finish.
const SHUTDOWN_SESSIONS_TIMEOUT: Duration = Duration::from_secs(5);
const SHUTDOWN_API_TIMEOUT: Duration = Duration::from_secs(2);

/// REST responses smaller than this are sent uncompressed.
const COMPRESS_MIN_BYTES: u16 = 1024;

// ── CLI ───────────────────────────────────────────────────────────────────────

#[derive(clap::Args, Debug)]
pub struct CommonArgs {
    /// Local IP address: listen address, or source address in --connect mode
    #[arg(short, long, default_value = "0.0.0.0")]
    pub address: IpAddr,

    /// Local TCP port: listen port (default 33000), or in --connect mode the
    /// first source port (default: kernel-chosen ephemeral port). With
    /// --sessions N and several targets, sessions use consecutive ports:
    /// PORT + target_index * N + session_index
    #[arg(short, long)]
    pub port: Option<u16>,

    /// Client mode: connect to each BMP speaker ADDR:PORT instead of listening
    #[arg(long, num_args = 1.., value_name = "ADDR:PORT")]
    pub connect: Vec<SocketAddr>,

    /// Number of parallel sessions to open to each --connect target
    #[arg(long, default_value_t = 1, requires = "connect",
          value_parser = clap::value_parser!(u32).range(1..))]
    pub sessions: u32,

    /// After a session closes (or a dial fails), dial again after SECS.
    /// Without it, a closed session stays closed until /reconnect is called.
    #[arg(long, value_name = "SECS", requires = "connect")]
    pub reconnect: Option<u64>,

    /// Close the session on the first message that fails to decode. By
    /// default the message is reported and skipped, and the session goes on;
    /// it is closed only when the stream itself can't be followed (a bad BMP
    /// version or message length).
    #[arg(long)]
    pub close_on_decode_error: bool,

    /// IP address for the REST API server (omit to disable)
    #[arg(long)]
    pub api_addr: Option<IpAddr>,

    /// TCP port for the REST API server
    #[arg(long, default_value_t = 3030, requires = "api_addr")]
    pub api_port: u16,

    /// Require this access token on every REST API request, as
    /// `Authorization: Bearer TOKEN` or HTTP Basic auth with TOKEN as the
    /// password. Falls back to the BMP_API_TOKEN environment variable, which
    /// keeps the token out of the process list.
    #[arg(long, value_name = "TOKEN", requires = "api_addr")]
    pub api_token: Option<String>,

    /// Log level for tracing output on stderr: off, error, warn, info, debug,
    /// trace
    #[arg(long, default_value = "info")]
    pub log_level: LevelFilter,
}

pub fn init_tracing(level: LevelFilter) {
    tracing_subscriber::fmt()
        .with_max_level(level)
        .with_writer(io::stderr)
        .init();
}

// ── Per-example hooks
// ─────────────────────────────────────────────────────────

/// A live session as seen by a [`Handler`].
pub struct Session {
    pub id: u64,
    pub addr: AddrInfo,
}

/// Per-example processing. Called from each session's own task, so
/// implementations must not block for long.
pub trait Handler: Send + Sync + 'static {
    fn on_message(&self, session: &Session, msg: &BmpMessage);

    /// Called for each message that fails to decode. The session then goes on,
    /// unless `err` leaves the stream out of sync or --close-on-decode-error
    /// is set, in which case it is closed next.
    fn on_decode_error(&self, _session: &Session, _err: &BmpCodecDecoderError) {}

    /// Called after the session is closed, for whatever reason.
    fn on_close(&self, _session: &Session) {}

    /// Called for every connection event, after it is printed per [`EventOut`].
    fn on_event(&self, _event: &Event) {}

    /// Called once when a shutdown starts, before sessions are closed (e.g. to
    /// release long-polling REST requests).
    fn on_shutdown(&self) {}

    /// Example-specific fields for /status, reported under "details".
    fn status(&self) -> Option<Value> {
        None
    }
}

/// Where `Event:` lines go. With `Handler`, nothing is printed here and the
/// handler's [`Handler::on_event`] does its own output.
#[derive(Clone, Copy)]
pub enum EventOut {
    Stdout,
    Stderr,
    Handler,
}

/// A connection event: connected, closed, connect_failed, paused, resumed.
pub struct Event {
    pub conn: u64,
    pub kind: &'static str,
    /// The BMP speaker's address (the dial target for connect_failed)
    pub remote: Option<SocketAddr>,
    pub time: String,
    /// Extra fields, in output order, after "conn" and "type"
    pub fields: Vec<(&'static str, Value)>,
}

impl Event {
    /// `"conn":1,"type":"closed",...` without braces or "time", so callers
    /// can add their own fields around it.
    pub fn body(&self) -> String {
        let mut out = format!("\"conn\":{},\"type\":{}", self.conn, json!(self.kind));
        for (k, v) in &self.fields {
            out.push_str(&format!(",{}:{}", json!(k), v));
        }
        out
    }
}

// ── Shared state
// ──────────────────────────────────────────────────────────────

/// A live TCP session.
struct ConnEntry {
    local: SocketAddr,
    remote: SocketAddr,
    /// Index into `App::slots` (connect mode only)
    slot: Option<usize>,
    /// Valid while the entry is in the registry: the session removes its entry
    /// (under the registry lock) before dropping the socket.
    #[cfg(unix)]
    fd: RawFd,
    /// Taken and fired by /clear to close the session locally.
    /// Carries the `closed` event's reason.
    close_tx: Option<oneshot::Sender<&'static str>>,
    /// true while /pause is in effect: the session stops reading the socket.
    pause: watch::Sender<bool>,
    paused_since: Option<String>,
    /// Written only by the session's own task, so no contention.
    messages: Arc<AtomicU64>,
    connected_at: String,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum SlotState {
    Dialing,
    Connected(u64),
    Waiting,
}

/// One (target, session index) pair in connect mode, redialed by its own task.
struct Slot {
    target: SocketAddr,
    session: u32,
    source: SocketAddr,
    state: Mutex<SlotState>,
    reconnect_now: Notify,
}

#[derive(Default)]
struct Counters {
    /// Sessions that reached ESTABLISHED (accepted or dialed)
    connections: AtomicU64,
    closed: AtomicU64,
    connect_failures: AtomicU64,
    decode_errors: AtomicU64,
    /// Messages from sessions that have closed; live ones are summed on demand
    closed_messages: AtomicU64,
}

struct App {
    program: &'static str,
    started: Instant,
    started_at: String,
    listen: Option<SocketAddr>,
    api: Option<SocketAddr>,
    sessions_per_target: u32,
    events: EventOut,
    handler: Arc<dyn Handler>,
    next_id: AtomicU64,
    conns: Mutex<HashMap<u64, ConnEntry>>,
    slots: Vec<Arc<Slot>>,
    reconnect: Option<Duration>,
    close_on_decode_error: bool,
    counters: Counters,
    /// Cancelled when a shutdown starts (POST /shutdown or a signal)
    shutdown: CancellationToken,
    shutdown_reason: Mutex<Option<&'static str>>,
    /// Cancelled once every session has closed after a shutdown request
    stopped: CancellationToken,
}

impl App {
    /// Start a clean shutdown; false if one is already in progress.
    fn request_shutdown(self: &Arc<Self>, reason: &'static str) -> bool {
        {
            let mut r = self.shutdown_reason.lock().unwrap();
            if r.is_some() {
                return false;
            }
            *r = Some(reason);
        }
        tracing::info!("shutting down ({reason})");
        self.shutdown.cancel();
        self.handler.on_shutdown();
        let app = self.clone();
        tokio::spawn(async move {
            let deadline = Instant::now() + SHUTDOWN_SESSIONS_TIMEOUT;
            // Sweep more than once: a session accepted just before the
            // cancel may register a moment later.
            for round in 0.. {
                {
                    let mut conns = app.conns.lock().unwrap();
                    if conns.is_empty() && round > 0 {
                        break;
                    }
                    for c in conns.values_mut() {
                        if let Some(tx) = c.close_tx.take() {
                            let _ = tx.send(reason);
                        }
                    }
                }
                if Instant::now() >= deadline {
                    tracing::warn!("shutdown: some sessions did not close in time");
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            app.stopped.cancel();
        });
        true
    }

    fn next_id(&self) -> u64 {
        self.next_id.fetch_add(1, Ordering::Relaxed)
    }

    /// Print `Event: {...}` (per `self.events`) and pass it to the handler.
    fn emit_event(
        &self,
        conn: u64,
        kind: &'static str,
        remote: Option<SocketAddr>,
        fields: Vec<(&'static str, Value)>,
    ) {
        let ev = Event {
            conn,
            kind,
            remote,
            time: now(),
            fields,
        };
        let line = || format!("Event: {{{},\"time\":{}}}", ev.body(), json!(ev.time));
        match self.events {
            EventOut::Stdout => println!("{}", line()),
            EventOut::Stderr => eprintln!("{}", line()),
            EventOut::Handler => {}
        }
        self.handler.on_event(&ev);
    }
}

// ── Helpers
// ───────────────────────────────────────────────────────────────────

pub fn now() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Micros, true)
}

fn errno_name(code: i32) -> Option<&'static str> {
    Some(match code {
        libc::ECONNREFUSED => "ECONNREFUSED",
        libc::ECONNRESET => "ECONNRESET",
        libc::ECONNABORTED => "ECONNABORTED",
        libc::ETIMEDOUT => "ETIMEDOUT",
        libc::EHOSTUNREACH => "EHOSTUNREACH",
        libc::ENETUNREACH => "ENETUNREACH",
        libc::ENETDOWN => "ENETDOWN",
        libc::EADDRINUSE => "EADDRINUSE",
        libc::EADDRNOTAVAIL => "EADDRNOTAVAIL",
        libc::EACCES => "EACCES",
        libc::EPERM => "EPERM",
        libc::EPIPE => "EPIPE",
        libc::EINVAL => "EINVAL",
        libc::EAFNOSUPPORT => "EAFNOSUPPORT",
        _ => return None,
    })
}

fn io_error_name(e: &io::Error) -> String {
    e.raw_os_error()
        .and_then(errno_name)
        .map(str::to_string)
        .unwrap_or_else(|| e.to_string())
}

/// The codec stringifies io errors ("... (os error 104)"); recover the errno
/// name.
fn io_error_str_name(s: &str) -> String {
    s.rsplit_once("(os error ")
        .and_then(|(_, rest)| rest.trim_end_matches(')').parse::<i32>().ok())
        .and_then(errno_name)
        .map(str::to_string)
        .unwrap_or_else(|| s.to_string())
}

// ── TCP_INFO
// ──────────────────────────────────────────────────────────────────

#[cfg(target_os = "linux")]
fn tcp_info(fd: RawFd) -> io::Result<Value> {
    // SAFETY: tcp_info is plain-old-data; getsockopt writes at most `len`
    // bytes.
    let mut info: libc::tcp_info = unsafe { std::mem::zeroed() };
    let mut len = std::mem::size_of::<libc::tcp_info>() as libc::socklen_t;
    let rc = unsafe {
        libc::getsockopt(
            fd,
            libc::IPPROTO_TCP,
            libc::TCP_INFO,
            &mut info as *mut _ as *mut libc::c_void,
            &mut len,
        )
    };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    let state = match info.tcpi_state {
        1 => "ESTABLISHED",
        2 => "SYN_SENT",
        3 => "SYN_RECV",
        4 => "FIN_WAIT1",
        5 => "FIN_WAIT2",
        6 => "TIME_WAIT",
        7 => "CLOSE",
        8 => "CLOSE_WAIT",
        9 => "LAST_ACK",
        10 => "LISTEN",
        11 => "CLOSING",
        _ => "UNKNOWN",
    };
    let opts = info.tcpi_options;
    Ok(json!({
        "state": state,
        "snd_mss": info.tcpi_snd_mss,
        "rcv_mss": info.tcpi_rcv_mss,
        "advmss": info.tcpi_advmss,
        "pmtu": info.tcpi_pmtu,
        "rtt_us": info.tcpi_rtt,
        "rttvar_us": info.tcpi_rttvar,
        "rto_us": info.tcpi_rto,
        "snd_cwnd": info.tcpi_snd_cwnd,
        "snd_ssthresh": info.tcpi_snd_ssthresh,
        "rcv_space": info.tcpi_rcv_space,
        "retransmits": info.tcpi_retransmits,
        "total_retrans": info.tcpi_total_retrans,
        "snd_wscale": info.tcpi_snd_rcv_wscale & 0x0f,
        "rcv_wscale": info.tcpi_snd_rcv_wscale >> 4,
        "options": {
            "timestamps": opts & 0x1 != 0,
            "sack": opts & 0x2 != 0,
            "wscale": opts & 0x4 != 0,
            "ecn": opts & 0x8 != 0,
        },
    }))
}

#[cfg(all(unix, not(target_os = "linux")))]
fn tcp_info(_fd: RawFd) -> io::Result<Value> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "TCP_INFO is only supported on Linux",
    ))
}

// ── Session handling
// ──────────────────────────────────────────────────────────

/// [`BmpCodec`], but a message that fails to parse is returned as an
/// `Ok(Some(Err(..)))` item rather than as a decoder error, which would end
/// the `Framed` stream.
///
/// BMP has no resync marker (RFC 7854 §4.1), but [`BmpCodec`] reads a whole
/// message by its length before parsing it, so the stream stays in sync after
/// a message that fails to parse. Only errors in the common header itself (a
/// bad version or length) leave it out of sync; those stay decoder errors.
#[derive(Debug, Default)]
struct SessionCodec(BmpCodec);

/// Whether the stream can't be followed after `err`.
fn out_of_sync(err: &BmpCodecDecoderError) -> bool {
    !matches!(
        err,
        BmpCodecDecoderError::BmpMessageParsingError(e)
            if !matches!(
                e,
                BmpMessageParsingError::UndefinedBmpVersion { .. }
                    | BmpMessageParsingError::InvalidBmpLength { .. }
            )
    )
}

impl Decoder for SessionCodec {
    type Item = Result<BmpMessage, BmpCodecDecoderError>;
    type Error = BmpCodecDecoderError;

    fn decode(&mut self, buf: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        match self.0.decode(buf) {
            Ok(msg) => Ok(msg.map(Ok)),
            Err(err) if out_of_sync(&err) => Err(err),
            Err(err) => Ok(Some(Err(err))),
        }
    }
}

/// Decode BMP messages from `stream` and pass them to the handler until the
/// stream closes. Registers the connection for the REST API while it is live.
async fn run_session(app: Arc<App>, id: u64, stream: TcpStream, slot: Option<usize>) {
    let local = stream
        .local_addr()
        .unwrap_or_else(|_| SocketAddr::from(([0, 0, 0, 0], 0)));
    let remote = stream
        .peer_addr()
        .unwrap_or_else(|_| SocketAddr::from(([0, 0, 0, 0], 0)));
    let (close_tx, mut close_rx) = oneshot::channel::<&'static str>();
    let (pause_tx, mut pause_rx) = watch::channel(false);
    let messages = Arc::new(AtomicU64::new(0));
    app.conns.lock().unwrap().insert(
        id,
        ConnEntry {
            local,
            remote,
            slot,
            #[cfg(unix)]
            fd: stream.as_raw_fd(),
            close_tx: Some(close_tx),
            pause: pause_tx,
            paused_since: None,
            messages: messages.clone(),
            connected_at: now(),
        },
    );
    app.counters.connections.fetch_add(1, Ordering::Relaxed);
    app.emit_event(
        id,
        "connected",
        Some(remote),
        vec![
            ("local", json!(local.to_string())),
            ("remote", json!(remote.to_string())),
        ],
    );

    let session = Session {
        id,
        addr: AddrInfo::new(local, remote),
    };
    let mut framed = Framed::new(stream, SessionCodec::default());
    let (by, reason) = loop {
        // While paused, stop polling the socket: the kernel receive buffer
        // fills and TCP flow control pushes back on the speaker.
        let paused = *pause_rx.borrow_and_update();
        tokio::select! {
            r = &mut close_rx => break ("local", r.unwrap_or("api_clear").to_string()),
            // The sender lives in the registry entry until we remove it below.
            _ = pause_rx.changed() => continue,
            item = framed.next(), if !paused => match item {
                None => break ("peer", "eof".to_string()),
                Some(Ok(Ok(msg))) => {
                    messages.fetch_add(1, Ordering::Relaxed);
                    app.handler.on_message(&session, &msg);
                }
                // A message that failed to parse; the stream is still in sync
                Some(Ok(Err(err))) => {
                    app.counters.decode_errors.fetch_add(1, Ordering::Relaxed);
                    app.handler.on_decode_error(&session, &err);
                    if app.close_on_decode_error {
                        break ("local", "decode_error".to_string());
                    }
                }
                Some(Err(BmpCodecDecoderError::IoError(e))) => break ("peer", io_error_str_name(&e)),
                Some(Err(BmpCodecDecoderError::Incomplete(_))) => {
                    break ("peer", "eof_mid_message".to_string())
                }
                // The stream is out of sync: the session can't go on
                Some(Err(err)) => {
                    app.counters.decode_errors.fetch_add(1, Ordering::Relaxed);
                    app.handler.on_decode_error(&session, &err);
                    break ("local", "decode_error".to_string());
                }
            }
        }
    };
    {
        // Deregister before the socket is dropped so /tcp_info never sees a
        // stale fd; fold the message count in under the same lock so /status
        // never double- or under-counts.
        let mut conns = app.conns.lock().unwrap();
        conns.remove(&id);
        app.counters
            .closed_messages
            .fetch_add(messages.load(Ordering::Relaxed), Ordering::Relaxed);
        app.counters.closed.fetch_add(1, Ordering::Relaxed);
    }
    drop(framed);
    app.handler.on_close(&session);
    app.emit_event(
        id,
        "closed",
        Some(remote),
        vec![("by", json!(by)), ("reason", json!(reason))],
    );
}

async fn accept_loop(app: Arc<App>, listener: TcpListener) -> io::Result<()> {
    loop {
        let (stream, _) = tokio::select! {
            r = listener.accept() => r?,
            _ = app.shutdown.cancelled() => return Ok(()),
        };
        let id = app.next_id();
        tokio::spawn(run_session(app.clone(), id, stream, None));
    }
}

async fn dial(source: SocketAddr, target: SocketAddr) -> io::Result<TcpStream> {
    let sock = if target.is_ipv4() {
        TcpSocket::new_v4()?
    } else {
        TcpSocket::new_v6()?
    };
    if !(source.ip().is_unspecified() && source.port() == 0) {
        sock.set_reuseaddr(true)?;
        sock.bind(source)?;
    }
    sock.connect(target).await
}

/// Keep one (target, session) slot connected according to --reconnect.
async fn run_slot(app: Arc<App>, idx: usize) {
    let slot = app.slots[idx].clone();
    loop {
        *slot.state.lock().unwrap() = SlotState::Dialing;
        let id = app.next_id();
        let dialed = tokio::select! {
            r = dial(slot.source, slot.target) => r,
            _ = app.shutdown.cancelled() => return,
        };
        if app.shutdown.is_cancelled() {
            return;
        }
        match dialed {
            Ok(stream) => {
                *slot.state.lock().unwrap() = SlotState::Connected(id);
                run_session(app.clone(), id, stream, Some(idx)).await;
            }
            Err(e) => {
                app.counters
                    .connect_failures
                    .fetch_add(1, Ordering::Relaxed);
                app.emit_event(
                    id,
                    "connect_failed",
                    Some(slot.target),
                    vec![
                        ("local", json!(slot.source.to_string())),
                        ("remote", json!(slot.target.to_string())),
                        ("error", json!(io_error_name(&e))),
                    ],
                );
            }
        }
        *slot.state.lock().unwrap() = SlotState::Waiting;
        let delay = async {
            match app.reconnect {
                Some(d) => tokio::time::sleep(d).await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            _ = delay => {}
            _ = slot.reconnect_now.notified() => {}
            _ = app.shutdown.cancelled() => return,
        }
    }
}

// ── REST API
// ──────────────────────────────────────────────────────────────────

type ApiResult = (StatusCode, Json<Value>);

fn api_error(status: StatusCode, msg: impl Into<String>) -> ApiResult {
    (status, Json(json!({ "error": msg.into() })))
}

fn conn_json(app: &App, id: u64, c: &ConnEntry) -> Value {
    let mut v = json!({
        "conn": id,
        "local": c.local.to_string(),
        "remote": c.remote.to_string(),
        "connected_at": c.connected_at,
        "messages": c.messages.load(Ordering::Relaxed),
        "state": if *c.pause.borrow() { "paused" } else { "running" },
    });
    if let Some(since) = &c.paused_since {
        v["paused_since"] = json!(since);
    }
    if let Some(slot) = c.slot.map(|i| &app.slots[i]) {
        v["target"] = json!(slot.target.to_string());
        v["session"] = json!(slot.session);
    }
    v
}

async fn api_status(State(app): State<Arc<App>>) -> Json<Value> {
    let (active, paused, live_messages) = {
        let conns = app.conns.lock().unwrap();
        let paused = conns.values().filter(|c| *c.pause.borrow()).count();
        let live: u64 = conns
            .values()
            .map(|c| c.messages.load(Ordering::Relaxed))
            .sum();
        // Read under the lock: run_session folds counts in under it too.
        (
            conns.len(),
            paused,
            live + app.counters.closed_messages.load(Ordering::Relaxed),
        )
    };
    let c = &app.counters;
    let mut v = json!({
        "status": if app.shutdown.is_cancelled() { "shutting_down" } else { "running" },
        "program": app.program,
        "pid": std::process::id(),
        "started_at": app.started_at,
        "uptime_secs": app.started.elapsed().as_secs(),
        "mode": if app.slots.is_empty() { "listen" } else { "connect" },
        "api": app.api.map(|a| a.to_string()),
        "connections": {
            "active": active,
            "paused": paused,
            "total": c.connections.load(Ordering::Relaxed),
            "closed": c.closed.load(Ordering::Relaxed),
            "connect_failures": c.connect_failures.load(Ordering::Relaxed),
        },
        "messages_received": live_messages,
        "decode_errors": c.decode_errors.load(Ordering::Relaxed),
    });
    if let Some(listen) = app.listen {
        v["listen"] = json!(listen.to_string());
    } else {
        let mut targets: Vec<String> = Vec::new();
        for s in &app.slots {
            let t = s.target.to_string();
            if !targets.contains(&t) {
                targets.push(t);
            }
        }
        let mut slots = HashMap::<&str, u64>::new();
        for s in &app.slots {
            let k = slot_state_name(*s.state.lock().unwrap());
            *slots.entry(k).or_default() += 1;
        }
        v["targets"] = json!(targets);
        v["sessions_per_target"] = json!(app.sessions_per_target);
        v["reconnect_secs"] = json!(app.reconnect.map(|d| d.as_secs()));
        v["slots"] = json!({
            "connected": slots.get("connected").copied().unwrap_or(0),
            "dialing": slots.get("dialing").copied().unwrap_or(0),
            "waiting": slots.get("waiting").copied().unwrap_or(0),
        });
    }
    if let Some(details) = app.handler.status() {
        v["details"] = details;
    }
    Json(v)
}

async fn api_sessions(State(app): State<Arc<App>>) -> Json<Value> {
    let conns = app.conns.lock().unwrap();
    let mut ids: Vec<_> = conns.keys().copied().collect();
    ids.sort_unstable();
    Json(json!(
        ids.iter()
            .map(|id| conn_json(&app, *id, &conns[id]))
            .collect::<Vec<_>>()
    ))
}

fn tcp_info_for(app: &App, id: u64, c: &ConnEntry) -> Value {
    let mut v = conn_json(app, id, c);
    #[cfg(unix)]
    match tcp_info(c.fd) {
        Ok(info) => v["tcp_info"] = info,
        Err(e) => v["error"] = json!(io_error_name(&e)),
    }
    v
}

/// `<ip>` or `<ip>:<port>` from a /client/ path segment. IPv6 with a port
/// must be bracketed: `[2001:db8::1]:33010`; `[2001:db8::1]` is also accepted.
#[derive(Clone, Copy)]
pub struct ClientSpec {
    ip: IpAddr,
    port: Option<u16>,
}

impl ClientSpec {
    pub fn parse(s: &str) -> Option<Self> {
        if let Ok(sa) = s.parse::<SocketAddr>() {
            return Some(Self {
                ip: sa.ip(),
                port: Some(sa.port()),
            });
        }
        let bare = s
            .strip_prefix('[')
            .and_then(|r| r.strip_suffix(']'))
            .unwrap_or(s);
        bare.parse::<IpAddr>()
            .ok()
            .map(|ip| Self { ip, port: None })
    }

    pub fn matches(&self, addr: SocketAddr) -> bool {
        addr.ip() == self.ip && self.port.is_none_or(|p| p == addr.port())
    }
}

impl std::fmt::Display for ClientSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.port {
            Some(p) => write!(f, "{}", SocketAddr::new(self.ip, p)),
            None => write!(f, "{}", self.ip),
        }
    }
}

fn parse_client(s: &str) -> Result<ClientSpec, ApiResult> {
    ClientSpec::parse(s).ok_or_else(|| {
        api_error(
            StatusCode::BAD_REQUEST,
            format!("'{s}' is not <ip> or <ip>:<port>"),
        )
    })
}

/// TCP_INFO for live sessions whose remote end matches `<ip>[:<port>]`.
async fn api_tcp_info_client(State(app): State<Arc<App>>, Path(client): Path<String>) -> ApiResult {
    let spec = match parse_client(&client) {
        Ok(spec) => spec,
        Err(e) => return e,
    };
    let conns = app.conns.lock().unwrap();
    let mut ids: Vec<_> = conns
        .iter()
        .filter(|(_, c)| spec.matches(c.remote))
        .map(|(id, _)| *id)
        .collect();
    if ids.is_empty() {
        return api_error(
            StatusCode::NOT_FOUND,
            format!("no live session with client {spec}"),
        );
    }
    ids.sort_unstable();
    let out: Vec<_> = ids
        .iter()
        .map(|id| tcp_info_for(&app, *id, &conns[id]))
        .collect();
    (StatusCode::OK, Json(json!(out)))
}

async fn api_tcp_info_id(State(app): State<Arc<App>>, Path(id): Path<u64>) -> ApiResult {
    let conns = app.conns.lock().unwrap();
    match conns.get(&id) {
        Some(c) => (StatusCode::OK, Json(tcp_info_for(&app, id, c))),
        None => api_error(
            StatusCode::NOT_FOUND,
            format!("no live session with conn id {id}"),
        ),
    }
}

/// Close every live session matching `pred`. In connect mode the slot then
/// redials after --reconnect SECS (or waits for /reconnect).
fn clear_where(app: &App, pred: impl Fn(u64, &ConnEntry) -> bool) -> ApiResult {
    let mut conns = app.conns.lock().unwrap();
    let mut cleared = Vec::new();
    for (id, c) in conns.iter_mut() {
        if pred(*id, c)
            && let Some(tx) = c.close_tx.take()
        {
            let _ = tx.send("api_clear");
            cleared.push(*id);
        }
    }
    if cleared.is_empty() {
        return api_error(StatusCode::NOT_FOUND, "no matching live session");
    }
    cleared.sort_unstable();
    let reconnect = if app.slots.is_empty() {
        json!("peer must redial (listen mode)")
    } else {
        match app.reconnect {
            Some(d) => json!(format!("after {}s", d.as_secs())),
            None => json!("on /reconnect only"),
        }
    };
    (
        StatusCode::OK,
        Json(json!({ "cleared": cleared, "reconnect": reconnect })),
    )
}

/// Close live sessions whose remote end matches `<ip>[:<port>]`.
async fn api_clear_client(State(app): State<Arc<App>>, Path(client): Path<String>) -> ApiResult {
    let spec = match parse_client(&client) {
        Ok(spec) => spec,
        Err(e) => return e,
    };
    clear_where(&app, |_, c| spec.matches(c.remote))
}

async fn api_clear_id(State(app): State<Arc<App>>, Path(id): Path<u64>) -> ApiResult {
    clear_where(&app, |cid, _| cid == id)
}

/// Redial --connect targets matching `<ip>[:<port>]` that are currently closed.
async fn api_reconnect_client(
    State(app): State<Arc<App>>,
    Path(client): Path<String>,
) -> ApiResult {
    let spec = match parse_client(&client) {
        Ok(spec) => spec,
        Err(e) => return e,
    };
    if app.slots.is_empty() {
        return api_error(
            StatusCode::BAD_REQUEST,
            "/reconnect is only available in --connect mode",
        );
    }
    let mut out = Vec::new();
    for slot in app.slots.iter().filter(|s| spec.matches(s.target)) {
        let state = *slot.state.lock().unwrap();
        let result = match state {
            SlotState::Waiting => {
                slot.reconnect_now.notify_one();
                json!("reconnecting")
            }
            SlotState::Dialing => json!("dialing"),
            SlotState::Connected(id) => json!(format!("already connected (conn {id})")),
        };
        out.push(
            json!({ "target": slot.target.to_string(), "session": slot.session, "result": result }),
        );
    }
    if out.is_empty() {
        return api_error(
            StatusCode::NOT_FOUND,
            format!("{spec} is not a --connect target"),
        );
    }
    (StatusCode::OK, Json(json!(out)))
}

fn slot_state_name(s: SlotState) -> &'static str {
    match s {
        SlotState::Dialing => "dialing",
        SlotState::Connected(_) => "connected",
        SlotState::Waiting => "waiting",
    }
}

/// Status of one live connection: conn_json, including "state"
/// (running/paused).
async fn api_status_id(State(app): State<Arc<App>>, Path(id): Path<u64>) -> ApiResult {
    let conns = app.conns.lock().unwrap();
    match conns.get(&id) {
        Some(c) => (StatusCode::OK, Json(conn_json(&app, id, c))),
        None => api_error(
            StatusCode::NOT_FOUND,
            format!("no live session with conn id {id}"),
        ),
    }
}

/// Status of the live connections from `<ip>[:<port>]` and, in connect mode,
/// of the matching --connect slots (so a closed or redialing target shows up).
async fn api_status_client(State(app): State<Arc<App>>, Path(client): Path<String>) -> ApiResult {
    let spec = match parse_client(&client) {
        Ok(spec) => spec,
        Err(e) => return e,
    };
    let sessions: Vec<_> = {
        let conns = app.conns.lock().unwrap();
        let mut ids: Vec<_> = conns
            .iter()
            .filter(|(_, c)| spec.matches(c.remote))
            .map(|(id, _)| *id)
            .collect();
        ids.sort_unstable();
        ids.iter()
            .map(|id| conn_json(&app, *id, &conns[id]))
            .collect()
    };
    let slots: Vec<_> = app
        .slots
        .iter()
        .filter(|s| spec.matches(s.target))
        .map(|s| {
            let st = *s.state.lock().unwrap();
            let mut v = json!({
                "target": s.target.to_string(),
                "session": s.session,
                "state": slot_state_name(st),
            });
            if let SlotState::Connected(id) = st {
                v["conn"] = json!(id);
            }
            v
        })
        .collect();
    if sessions.is_empty() && slots.is_empty() {
        return api_error(
            StatusCode::NOT_FOUND,
            format!("no live session or --connect target matching {spec}"),
        );
    }
    let mut v = json!({ "client": spec.to_string(), "sessions": sessions });
    if !app.slots.is_empty() {
        v["slots"] = json!(slots);
    }
    (StatusCode::OK, Json(v))
}

/// Pause (stop reading) or resume every live session matching `pred`.
fn pause_where(app: &App, pause: bool, pred: impl Fn(u64, &ConnEntry) -> bool) -> ApiResult {
    let mut out = Vec::new();
    let mut changed = Vec::new();
    {
        let mut conns = app.conns.lock().unwrap();
        for (id, c) in conns.iter_mut() {
            if !pred(*id, c) {
                continue;
            }
            let result = if *c.pause.borrow() == pause {
                if pause {
                    "already paused"
                } else {
                    "already running"
                }
            } else {
                c.pause.send_replace(pause);
                c.paused_since = pause.then(now);
                changed.push((*id, c.remote));
                if pause { "paused" } else { "resumed" }
            };
            out.push((
                *id,
                json!({ "conn": id, "remote": c.remote.to_string(), "result": result }),
            ));
        }
    }
    if out.is_empty() {
        return api_error(StatusCode::NOT_FOUND, "no matching live session");
    }
    changed.sort_unstable();
    for (id, remote) in changed {
        app.emit_event(
            id,
            if pause { "paused" } else { "resumed" },
            Some(remote),
            vec![("remote", json!(remote.to_string()))],
        );
    }
    out.sort_unstable_by_key(|(id, _)| *id);
    (
        StatusCode::OK,
        Json(json!(out.into_iter().map(|(_, v)| v).collect::<Vec<_>>())),
    )
}

async fn api_pause_client(State(app): State<Arc<App>>, Path(client): Path<String>) -> ApiResult {
    match parse_client(&client) {
        Ok(spec) => pause_where(&app, true, |_, c| spec.matches(c.remote)),
        Err(e) => e,
    }
}

async fn api_pause_id(State(app): State<Arc<App>>, Path(id): Path<u64>) -> ApiResult {
    pause_where(&app, true, |cid, _| cid == id)
}

async fn api_resume_client(State(app): State<Arc<App>>, Path(client): Path<String>) -> ApiResult {
    match parse_client(&client) {
        Ok(spec) => pause_where(&app, false, |_, c| spec.matches(c.remote)),
        Err(e) => e,
    }
}

async fn api_resume_id(State(app): State<Arc<App>>, Path(id): Path<u64>) -> ApiResult {
    pause_where(&app, false, |cid, _| cid == id)
}

// ── REST API auth
// ─────────────────────────────────────────────────────────────

fn base64_decode(s: &str) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    let (mut acc, mut bits) = (0u32, 0u32);
    for c in s.trim_end_matches('=').bytes() {
        let v = match c {
            b'A'..=b'Z' => c - b'A',
            b'a'..=b'z' => c - b'a' + 26,
            b'0'..=b'9' => c - b'0' + 52,
            b'+' | b'-' => 62,
            b'/' | b'_' => 63,
            _ => return None,
        } as u32;
        acc = (acc << 6) | v;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((acc >> bits) as u8);
            acc &= (1 << bits) - 1;
        }
    }
    Some(out)
}

/// Compare without an early exit on the first differing byte.
fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |d, (x, y)| d | (x ^ y)) == 0
}

fn authorized(headers: &HeaderMap, token: &str) -> bool {
    let Some((scheme, cred)) = headers
        .get(header::AUTHORIZATION)
        .and_then(|h| h.to_str().ok())
        .and_then(|h| h.trim().split_once(' '))
    else {
        return false;
    };
    let cred = cred.trim();
    if scheme.eq_ignore_ascii_case("bearer") {
        ct_eq(cred.as_bytes(), token.as_bytes())
    } else if scheme.eq_ignore_ascii_case("basic") {
        base64_decode(cred)
            .and_then(|raw| String::from_utf8(raw).ok())
            .and_then(|up| {
                up.split_once(':')
                    .map(|(_, p)| ct_eq(p.as_bytes(), token.as_bytes()))
            })
            .unwrap_or(false)
    } else {
        false
    }
}

async fn require_token(State(token): State<Arc<str>>, req: Request, next: Next) -> Response {
    if authorized(req.headers(), &token) {
        return next.run(req).await;
    }
    (
        StatusCode::UNAUTHORIZED,
        [(header::WWW_AUTHENTICATE, "Basic realm=\"bmp\"")],
        Json(json!({ "error": "missing or invalid access token" })),
    )
        .into_response()
}

/// Shut the process down cleanly. The response is sent before sessions close.
async fn api_shutdown(State(app): State<Arc<App>>) -> ApiResult {
    let sessions = app.conns.lock().unwrap().len();
    let status = if app.request_shutdown("api_shutdown") {
        "shutting down"
    } else {
        "already shutting down"
    };
    (
        StatusCode::ACCEPTED,
        Json(json!({ "status": status, "pid": std::process::id(), "sessions": sessions })),
    )
}

/// SIGINT/SIGTERM start a clean shutdown; a second one exits at once.
async fn handle_signals(app: Arc<App>) {
    #[cfg(unix)]
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
    loop {
        #[cfg(unix)]
        let sigterm = async {
            match term.as_mut() {
                Some(t) => {
                    t.recv().await;
                }
                None => std::future::pending().await,
            }
        };
        #[cfg(not(unix))]
        let sigterm = std::future::pending::<()>();
        tokio::select! {
            r = tokio::signal::ctrl_c() => {
                if r.is_err() {
                    return; // no signal support
                }
            }
            _ = sigterm => {}
        }
        if !app.request_shutdown("signal") {
            eprintln!("second signal: exiting now");
            std::process::exit(130);
        }
    }
}

fn api_router(app: Arc<App>) -> Router {
    Router::new()
        .route("/shutdown", post(api_shutdown))
        .route("/status", get(api_status))
        .route("/status/conn_id/{id}", get(api_status_id))
        .route("/status/client/{client}", get(api_status_client))
        .route(
            "/pause/client/{client}",
            get(api_pause_client).post(api_pause_client),
        )
        .route("/pause/conn_id/{id}", get(api_pause_id).post(api_pause_id))
        .route(
            "/resume/client/{client}",
            get(api_resume_client).post(api_resume_client),
        )
        .route(
            "/resume/conn_id/{id}",
            get(api_resume_id).post(api_resume_id),
        )
        .route("/sessions", get(api_sessions))
        .route("/tcp_info/client/{client}", get(api_tcp_info_client))
        .route("/tcp_info/conn_id/{id}", get(api_tcp_info_id))
        .route(
            "/clear/client/{client}",
            get(api_clear_client).post(api_clear_client),
        )
        .route("/clear/conn_id/{id}", get(api_clear_id).post(api_clear_id))
        .route(
            "/reconnect/client/{client}",
            get(api_reconnect_client).post(api_reconnect_client),
        )
        .with_state(app)
}

// ── Startup
// ───────────────────────────────────────────────────────────────────

/// Source address for connect-mode slots: an unspecified -a follows the
/// target's address family.
fn source_addr(local_ip: IpAddr, port: u16, target: SocketAddr) -> Result<SocketAddr, String> {
    let ip = match (local_ip, target) {
        (ip, t) if ip.is_unspecified() && t.is_ipv4() => IpAddr::V4(Ipv4Addr::UNSPECIFIED),
        (ip, _) if ip.is_unspecified() => IpAddr::V6(Ipv6Addr::UNSPECIFIED),
        (ip, t) if ip.is_ipv4() != t.is_ipv4() => {
            return Err(format!(
                "source address {ip} and target {t} are different address families"
            ));
        }
        (ip, _) => ip,
    };
    Ok(SocketAddr::new(ip, port))
}

/// A running collector, returned by [`start`].
pub struct Server {
    /// None once it has completed (a JoinHandle must not be polled again)
    bmp: Option<JoinHandle<io::Result<()>>>,
    api: Option<JoinHandle<()>>,
    app: Arc<App>,
}

impl Server {
    /// Cancelled as soon as a shutdown starts, for examples with their own
    /// main loop (sessions are still closing at that point).
    pub fn shutdown_token(&self) -> CancellationToken {
        self.app.shutdown.clone()
    }

    /// Wait until a shutdown has completed: every session closed (its
    /// `closed` event emitted) and in-flight REST requests answered. Returns
    /// an error if the BMP listener fails first.
    pub async fn wait(&mut self) -> Result<(), BoxError> {
        let mut ended = None;
        if let Some(bmp) = self.bmp.as_mut() {
            tokio::select! {
                r = bmp => ended = Some(r),
                _ = self.app.stopped.cancelled() => {}
            }
        }
        if let Some(r) = ended {
            self.bmp = None;
            r??; // the listener failed; Ok only after a shutdown cancelled it
        }
        self.app.stopped.cancelled().await;
        if let Some(api) = self.api.take() {
            let _ = tokio::time::timeout(SHUTDOWN_API_TIMEOUT, api).await;
        }
        Ok(())
    }
}

/// Bind the BMP listener (or set up --connect slots) and the REST API, then
/// run them in the background. `extra_routes` are merged into the REST API
/// alongside the common endpoints. Bind errors are returned here; the handle
/// resolves only if the BMP listener fails later.
pub async fn start(
    program: &'static str,
    args: &CommonArgs,
    handler: Arc<dyn Handler>,
    events: EventOut,
    extra_routes: Router,
) -> Result<Server, BoxError> {
    let mut slots = Vec::new();
    for (t, target) in args.connect.iter().enumerate() {
        for s in 0..args.sessions {
            let port = match args.port {
                None | Some(0) => 0,
                Some(base) => {
                    u16::try_from(base as u64 + t as u64 * args.sessions as u64 + s as u64)
                        .map_err(|_| {
                            format!("source port for {target} session {s} exceeds 65535")
                        })?
                }
            };
            slots.push(Arc::new(Slot {
                target: *target,
                session: s,
                source: source_addr(args.address, port, *target)?,
                state: Mutex::new(SlotState::Waiting),
                reconnect_now: Notify::new(),
            }));
        }
    }

    let listener = if slots.is_empty() {
        let local = SocketAddr::new(args.address, args.port.unwrap_or(DEFAULT_LISTEN_PORT));
        let l = TcpListener::bind(local).await?;
        tracing::info!("listening for BMP on {local}");
        Some((l, local))
    } else {
        None
    };

    let api = args.api_addr.map(|ip| SocketAddr::new(ip, args.api_port));
    let app = Arc::new(App {
        program,
        started: Instant::now(),
        started_at: now(),
        listen: listener.as_ref().map(|(_, a)| *a),
        api,
        sessions_per_target: args.sessions,
        events,
        handler,
        next_id: AtomicU64::new(1),
        conns: Mutex::new(HashMap::new()),
        slots,
        reconnect: args.reconnect.map(Duration::from_secs),
        close_on_decode_error: args.close_on_decode_error,
        counters: Counters::default(),
        shutdown: CancellationToken::new(),
        shutdown_reason: Mutex::new(None),
        stopped: CancellationToken::new(),
    });
    tokio::spawn(handle_signals(app.clone()));

    let mut api_task = None;
    if let Some(api_socket) = api {
        let api_listener = TcpListener::bind(api_socket).await?;
        tracing::info!("REST API listening on {api_socket}");
        let mut router = api_router(app.clone()).merge(extra_routes);
        let token = args
            .api_token
            .clone()
            .or_else(|| std::env::var("BMP_API_TOKEN").ok())
            .filter(|t| !t.is_empty());
        match token {
            Some(t) => {
                router = router.layer(middleware::from_fn_with_state(
                    Arc::<str>::from(t),
                    require_token,
                ));
                tracing::info!("REST API requires an access token");
            }
            None => tracing::info!("REST API has no access token (see --api-token)"),
        }
        // Outermost layer: compress every response, including errors, when the
        // client sends `Accept-Encoding: zstd` or `gzip`. Small bodies aren't
        // worth the framing overhead.
        router = router.layer(
            CompressionLayer::new()
                .zstd(true)
                .gzip(true)
                .compress_when(DefaultPredicate::new().and(SizeAbove::new(COMPRESS_MIN_BYTES))),
        );
        let stop = app.shutdown.clone();
        api_task = Some(tokio::spawn(async move {
            // Graceful: stop accepting, let in-flight requests (including the
            // /shutdown response itself) finish.
            if let Err(e) = axum::serve(api_listener, router)
                .with_graceful_shutdown(stop.cancelled_owned())
                .await
            {
                tracing::error!("REST API server error: {e}");
            }
        }));
    }

    let bmp_app = app.clone();
    let bmp = match listener {
        Some((l, _)) => tokio::spawn(accept_loop(bmp_app, l)),
        None => tokio::spawn(async move {
            let app = bmp_app;
            let tasks: Vec<_> = (0..app.slots.len())
                .map(|i| tokio::spawn(run_slot(app.clone(), i)))
                .collect();
            for t in tasks {
                t.await.map_err(io::Error::other)?;
            }
            Ok(())
        }),
    };
    Ok(Server {
        bmp: Some(bmp),
        api: api_task,
        app,
    })
}
