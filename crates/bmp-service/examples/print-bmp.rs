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

//! Print BMP messages as JSON, one per line.
//!
//! Listen mode (default): accept BMP sessions on `-a/-p`.
//! Connect mode (`--connect`): dial each target instead, binding `-a/-p` as
//! the source address.
//!
//! stdout carries only `Received:` and `Event:` lines; tracing logs go to
//! stderr and are filtered by `--log-level`.

use std::collections::HashMap;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::routing::get;
use axum::{Json, Router};
use clap::Parser;
use futures_util::StreamExt;
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::{Notify, oneshot};
use tokio_util::codec::Framed;
use tracing::level_filters::LevelFilter;

use netgauze_bmp_pkt::codec::{BmpCodec, BmpCodecDecoderError};
use netgauze_bmp_service::AddrInfo;

#[cfg(unix)]
use std::os::fd::{AsRawFd, RawFd};

const DEFAULT_LISTEN_PORT: u16 = 33000;

#[derive(Parser)]
#[command(about = "Print BMP messages received from BMP speakers")]
struct Cli {
    /// Local IP address: listen address, or source address in --connect mode
    #[arg(short, long, default_value = "0.0.0.0")]
    address: IpAddr,

    /// Local TCP port: listen port (default 33000), or in --connect mode the
    /// first source port (default: kernel-chosen ephemeral port). With
    /// --sessions N and several targets, sessions use consecutive ports:
    /// PORT + target_index * N + session_index
    #[arg(short, long)]
    port: Option<u16>,

    /// Client mode: connect to each BMP speaker ADDR:PORT instead of listening
    #[arg(long, num_args = 1.., value_name = "ADDR:PORT")]
    connect: Vec<SocketAddr>,

    /// Number of parallel sessions to open to each --connect target
    #[arg(long, default_value_t = 1, requires = "connect",
          value_parser = clap::value_parser!(u32).range(1..))]
    sessions: u32,

    /// After a session closes (or a dial fails), dial again after SECS.
    /// Without it, a closed session stays closed until /reconnect is called.
    #[arg(long, value_name = "SECS", requires = "connect")]
    reconnect: Option<u64>,

    /// IP address for the REST API server (omit to disable)
    #[arg(long)]
    api_addr: Option<IpAddr>,

    /// TCP port for the REST API server
    #[arg(long, default_value_t = 3030, requires = "api_addr")]
    api_port: u16,

    /// Log level for tracing output on stderr: off, error, warn, info, debug, trace
    #[arg(long, default_value = "info")]
    log_level: LevelFilter,
}

// ── Shared state ──────────────────────────────────────────────────────────────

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
    close_tx: Option<oneshot::Sender<()>>,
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

struct App {
    next_id: AtomicU64,
    conns: Mutex<HashMap<u64, ConnEntry>>,
    slots: Vec<Arc<Slot>>,
    reconnect: Option<Duration>,
}

impl App {
    fn next_id(&self) -> u64 {
        self.next_id.fetch_add(1, Ordering::Relaxed)
    }
}

// ── Output helpers ────────────────────────────────────────────────────────────

fn now() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Micros, true)
}

/// Print `Event: {...}` with keys in the given order, followed by "time".
fn emit_event(fields: &[(&str, Value)]) {
    let mut out = String::from("{");
    for (k, v) in fields {
        out.push_str(&format!("{}:{},", json!(k), v));
    }
    out.push_str(&format!("\"time\":{}}}", json!(now())));
    println!("Event: {out}");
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

/// The codec stringifies io errors ("... (os error 104)"); recover the errno name.
fn io_error_str_name(s: &str) -> String {
    s.rsplit_once("(os error ")
        .and_then(|(_, rest)| rest.trim_end_matches(')').parse::<i32>().ok())
        .and_then(errno_name)
        .map(str::to_string)
        .unwrap_or_else(|| s.to_string())
}

// ── TCP_INFO ──────────────────────────────────────────────────────────────────

#[cfg(target_os = "linux")]
fn tcp_info(fd: RawFd) -> io::Result<Value> {
    // SAFETY: tcp_info is plain-old-data; getsockopt writes at most `len` bytes.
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

// ── Session handling ──────────────────────────────────────────────────────────

/// Decode and print BMP messages from `stream` until it closes. Registers the
/// connection for the REST API while it is live.
async fn run_session(app: Arc<App>, id: u64, stream: TcpStream, slot: Option<usize>) {
    let local = stream
        .local_addr()
        .unwrap_or_else(|_| SocketAddr::from(([0, 0, 0, 0], 0)));
    let remote = stream
        .peer_addr()
        .unwrap_or_else(|_| SocketAddr::from(([0, 0, 0, 0], 0)));
    let (close_tx, mut close_rx) = oneshot::channel::<()>();
    app.conns.lock().unwrap().insert(
        id,
        ConnEntry {
            local,
            remote,
            slot,
            #[cfg(unix)]
            fd: stream.as_raw_fd(),
            close_tx: Some(close_tx),
        },
    );
    emit_event(&[
        ("conn", json!(id)),
        ("type", json!("connected")),
        ("local", json!(local.to_string())),
        ("remote", json!(remote.to_string())),
    ]);

    let tag = serde_json::to_string(&AddrInfo::new(local, remote)).unwrap();
    let mut framed = Framed::new(stream, BmpCodec::default());
    let (by, reason) = loop {
        tokio::select! {
            _ = &mut close_rx => break ("local", "api_clear".to_string()),
            item = framed.next() => match item {
                None => break ("peer", "eof".to_string()),
                Some(Ok(msg)) => {
                    println!(
                        "Received: {{\"Ok\":{{\"conn\":{id},\"tag\":{tag},\"value\":{}}}}}",
                        serde_json::to_string(&msg).unwrap()
                    );
                }
                Some(Err(BmpCodecDecoderError::IoError(e))) => break ("peer", io_error_str_name(&e)),
                Some(Err(BmpCodecDecoderError::Incomplete(_))) => {
                    break ("peer", "eof_mid_message".to_string())
                }
                Some(Err(err)) => {
                    println!(
                        "Received: {{\"Err\":{{\"conn\":{id},\"tag\":{tag},\"value\":{}}}}}",
                        serde_json::to_string(&err).unwrap()
                    );
                    break ("local", "decode_error".to_string());
                }
            }
        }
    };
    // Deregister before the socket is dropped so /tcp_info never sees a stale fd.
    app.conns.lock().unwrap().remove(&id);
    drop(framed);
    emit_event(&[
        ("conn", json!(id)),
        ("type", json!("closed")),
        ("by", json!(by)),
        ("reason", json!(reason)),
    ]);
}

async fn serve_listen(app: Arc<App>, local: SocketAddr) -> io::Result<()> {
    let listener = TcpListener::bind(local).await?;
    tracing::info!("listening for BMP on {local}");
    loop {
        let (stream, _) = listener.accept().await?;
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
        match dial(slot.source, slot.target).await {
            Ok(stream) => {
                *slot.state.lock().unwrap() = SlotState::Connected(id);
                run_session(app.clone(), id, stream, Some(idx)).await;
            }
            Err(e) => emit_event(&[
                ("conn", json!(id)),
                ("type", json!("connect_failed")),
                ("local", json!(slot.source.to_string())),
                ("remote", json!(slot.target.to_string())),
                ("error", json!(io_error_name(&e))),
            ]),
        }
        *slot.state.lock().unwrap() = SlotState::Waiting;
        match app.reconnect {
            Some(delay) => tokio::select! {
                _ = tokio::time::sleep(delay) => {}
                _ = slot.reconnect_now.notified() => {}
            },
            None => slot.reconnect_now.notified().await,
        }
    }
}

// ── REST API ──────────────────────────────────────────────────────────────────

type ApiResult = (StatusCode, Json<Value>);

fn api_error(status: StatusCode, msg: impl Into<String>) -> ApiResult {
    (status, Json(json!({ "error": msg.into() })))
}

fn conn_json(app: &App, id: u64, c: &ConnEntry) -> Value {
    let mut v = json!({
        "conn": id,
        "local": c.local.to_string(),
        "remote": c.remote.to_string(),
    });
    if let Some(slot) = c.slot.map(|i| &app.slots[i]) {
        v["target"] = json!(slot.target.to_string());
        v["session"] = json!(slot.session);
    }
    v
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
            let _ = tx.send(());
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

/// `<ip>` or `<ip>:<port>` from a /client/ path segment. IPv6 with a port
/// must be bracketed: `[2001:db8::1]:33010`; `[2001:db8::1]` is also accepted.
#[derive(Clone, Copy)]
struct ClientSpec {
    ip: IpAddr,
    port: Option<u16>,
}

impl ClientSpec {
    fn parse(s: &str) -> Option<Self> {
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

    fn matches(&self, addr: SocketAddr) -> bool {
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

fn api_router(app: Arc<App>) -> Router {
    Router::new()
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

// ── main ──────────────────────────────────────────────────────────────────────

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

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync + 'static>> {
    let cli = Cli::parse();
    tracing_subscriber::fmt()
        .with_max_level(cli.log_level)
        .with_writer(io::stderr)
        .init();

    let mut slots = Vec::new();
    for (t, target) in cli.connect.iter().enumerate() {
        for s in 0..cli.sessions {
            let port = match cli.port {
                None | Some(0) => 0,
                Some(base) => u16::try_from(
                    base as u64 + t as u64 * cli.sessions as u64 + s as u64,
                )
                .map_err(|_| format!("source port for {target} session {s} exceeds 65535"))?,
            };
            slots.push(Arc::new(Slot {
                target: *target,
                session: s,
                source: source_addr(cli.address, port, *target)?,
                state: Mutex::new(SlotState::Waiting),
                reconnect_now: Notify::new(),
            }));
        }
    }

    let app = Arc::new(App {
        next_id: AtomicU64::new(1),
        conns: Mutex::new(HashMap::new()),
        slots,
        reconnect: cli.reconnect.map(Duration::from_secs),
    });

    if let Some(api_ip) = cli.api_addr {
        let api_socket = SocketAddr::new(api_ip, cli.api_port);
        let listener = TcpListener::bind(api_socket).await?;
        tracing::info!("REST API listening on {api_socket}");
        let router = api_router(app.clone());
        tokio::spawn(async move {
            if let Err(e) = axum::serve(listener, router).await {
                tracing::error!("REST API server error: {e}");
            }
        });
    }

    if app.slots.is_empty() {
        let local = SocketAddr::new(cli.address, cli.port.unwrap_or(DEFAULT_LISTEN_PORT));
        serve_listen(app, local).await?;
    } else {
        let tasks: Vec<_> = (0..app.slots.len())
            .map(|i| tokio::spawn(run_slot(app.clone(), i)))
            .collect();
        for t in tasks {
            t.await?;
        }
    }
    Ok(())
}
