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
//! stdout carries only `Received:` and `Event:` lines (none with --quiet);
//! tracing logs go to stderr and are filtered by `--log-level`.
//!
//! With --record, every Received (Ok and Err) and Event line is also kept in
//! memory with a sequence number (from 0) and served by the REST API:
//!   GET /records[?since=<seq>&limit=<n>&wait=<secs>]
//!   GET /records/filter?<key>=<val>[&...][&since=..&limit=..&wait=..]
//!       keys: record_type, conn, client, peer, view (ANDed)
//!   GET /records/stats
//!   GET /mark
//! Common endpoints (status, sessions, pause, ...) are listed in common/mod.rs.

#[path = "common/mod.rs"]
mod common;

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::hash::{BuildHasher, Hash, Hasher};
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::{Query, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use clap::Parser;
use serde_json::{Value, json};
use tokio::sync::watch;

use netgauze_bmp_pkt::codec::BmpCodecDecoderError;
use netgauze_bmp_pkt::{BmpMessage, BmpPeerType, PeerHeader};

use common::{BoxError, ClientSpec, CommonArgs, Event, EventOut, Handler, Session, now};

/// Records returned per /records call when `limit` is not given.
const DEFAULT_LIMIT: usize = 10_000;

#[derive(Parser)]
#[command(about = "Print BMP messages received from BMP speakers")]
struct Cli {
    #[command(flatten)]
    common: CommonArgs,

    /// Keep every Received and Event record in memory for the /records API
    #[arg(long)]
    record: bool,

    /// With --record, keep at most N records; the oldest are dropped first
    /// (dropped counts are reported by /records and /records/stats)
    #[arg(long, value_name = "N", requires = "record",
          value_parser = clap::value_parser!(u64).range(1..))]
    max_records: Option<u64>,

    /// Do not write Received/Event lines to stdout
    #[arg(long)]
    quiet: bool,
}

// ── Record metadata (for /records/filter and /records/stats)
// ──────────────────

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Ok,
    Err,
    Event,
}

impl Kind {
    const fn name(self) -> &'static str {
        match self {
            Kind::Ok => "ok",
            Kind::Err => "err",
            Kind::Event => "event",
        }
    }
}

const MESSAGE_TYPES: &[&str] = &[
    "initiation",
    "termination",
    "peer_up",
    "peer_down",
    "route_monitoring",
    "route_mirroring",
    "statistics",
    "experimental",
];
const ERR_TYPE: &str = "decode_error";
const EVENT_TYPES: &[&str] = &["connected", "closed", "connect_failed", "paused", "resumed"];
const VIEWS: &[&str] = &[
    "loc-rib",
    "adj-rib-in-pre",
    "adj-rib-in-post",
    "adj-rib-out-pre",
    "adj-rib-out-post",
];

struct Meta {
    kind: Kind,
    /// BMP message type, "decode_error", or the event type
    rtype: &'static str,
    conn: u64,
    /// BMP speaker address
    client: Option<SocketAddr>,
    /// BGP peer address from the per-peer header
    peer: Option<IpAddr>,
    view: Option<&'static str>,
}

fn message_type(msg: &BmpMessage) -> (&'static str, Option<&PeerHeader>) {
    match msg {
        BmpMessage::V3(v) => {
            use netgauze_bmp_pkt::v3::BmpMessageValue::*;
            match v {
                RouteMonitoring(m) => ("route_monitoring", Some(m.peer_header())),
                StatisticsReport(m) => ("statistics", Some(m.peer_header())),
                PeerDownNotification(m) => ("peer_down", Some(m.peer_header())),
                PeerUpNotification(m) => ("peer_up", Some(m.peer_header())),
                Initiation(_) => ("initiation", None),
                Termination(_) => ("termination", None),
                RouteMirroring(m) => ("route_mirroring", Some(m.peer_header())),
                Experimental251(_) | Experimental252(_) | Experimental253(_)
                | Experimental254(_) => ("experimental", None),
            }
        }
        BmpMessage::V4(v) => {
            use netgauze_bmp_pkt::v4::BmpMessageValue::*;
            match v {
                RouteMonitoring(m) => ("route_monitoring", Some(m.peer_header())),
                StatisticsReport(m) => ("statistics", Some(m.peer_header())),
                PeerDownNotification(m) => ("peer_down", Some(m.peer_header())),
                PeerUpNotification(m) => ("peer_up", Some(m.peer_header())),
                Initiation(_) => ("initiation", None),
                Termination(_) => ("termination", None),
                RouteMirroring(m) => ("route_mirroring", Some(m.peer_header())),
                Experimental251(_) | Experimental252(_) | Experimental253(_)
                | Experimental254(_) => ("experimental", None),
            }
        }
    }
}

/// Headers without the V flag (e.g. Loc-RIB) can decode an IPv4 peer as the
/// IPv4-compatible IPv6 form (::c000:201); compare such addresses as IPv4.
fn norm_ip(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v6) => v6.to_ipv4().map_or(ip, IpAddr::V4),
        v4 => v4,
    }
}

fn view_of(peer_type: BmpPeerType) -> Option<&'static str> {
    match peer_type {
        BmpPeerType::LocRibInstancePeer { .. } => Some("loc-rib"),
        BmpPeerType::GlobalInstancePeer {
            adj_rib_out,
            post_policy,
            ..
        }
        | BmpPeerType::RdInstancePeer {
            adj_rib_out,
            post_policy,
            ..
        }
        | BmpPeerType::LocalInstancePeer {
            adj_rib_out,
            post_policy,
            ..
        } => Some(match (adj_rib_out, post_policy) {
            (false, false) => "adj-rib-in-pre",
            (false, true) => "adj-rib-in-post",
            (true, false) => "adj-rib-out-pre",
            (true, true) => "adj-rib-out-post",
        }),
        _ => None,
    }
}

// ── Record buffer
// ─────────────────────────────────────────────────────────────

struct Record {
    seq: u64,
    meta: Meta,
    /// The complete record JSON, serialized once
    json: Box<str>,
}

#[derive(Default, Clone, Copy)]
struct Count {
    total: u64,
    kept: u64,
}

#[derive(Default)]
struct Buffer {
    records: VecDeque<Arc<Record>>,
    /// Sequence number of the next record
    next: u64,
    dropped: u64,
    by_kind: BTreeMap<&'static str, Count>,
    by_type: BTreeMap<&'static str, Count>,
}

impl Buffer {
    /// Oldest kept sequence number (== next when empty)
    fn first(&self) -> u64 {
        self.next - self.records.len() as u64
    }
}

struct Recorder {
    run: String,
    max: Option<usize>,
    buf: Mutex<Buffer>,
    /// Carries `Buffer::next`; /records?wait= waits on it.
    next_tx: watch::Sender<u64>,
}

impl Recorder {
    fn new(max: Option<u64>) -> Self {
        // Unique per run: random-keyed hash of pid and start time.
        let mut h = std::collections::hash_map::RandomState::new().build_hasher();
        std::process::id().hash(&mut h);
        std::time::SystemTime::now().hash(&mut h);
        Self {
            run: format!("{:016x}", h.finish()),
            max: max.map(|m| m as usize),
            buf: Mutex::new(Buffer::default()),
            next_tx: watch::channel(0).0,
        }
    }

    /// Append a record; the caller holds the lock and has used `buf.next` as
    /// its seq.
    fn push(&self, buf: &mut Buffer, meta: Meta, json: String) {
        let seq = buf.next;
        for (map, key) in [
            (&mut buf.by_kind, meta.kind.name()),
            (&mut buf.by_type, meta.rtype),
        ] {
            let c = map.entry(key).or_default();
            c.total += 1;
            c.kept += 1;
        }
        buf.records.push_back(Arc::new(Record {
            seq,
            meta,
            json: json.into(),
        }));
        buf.next += 1;
        if let Some(max) = self.max {
            while buf.records.len() > max {
                let old = buf.records.pop_front().unwrap();
                buf.by_kind.get_mut(old.meta.kind.name()).unwrap().kept -= 1;
                buf.by_type.get_mut(old.meta.rtype).unwrap().kept -= 1;
                if buf.dropped == 0 {
                    tracing::warn!(
                        "--max-records {max} reached: dropping the oldest records \
                         (see /records/stats)"
                    );
                }
                buf.dropped += 1;
            }
        }
        self.next_tx.send_replace(buf.next);
    }
}

// ── Output ────────────────────────────────────────────────────────────────────

struct Printer {
    quiet: bool,
    rec: Option<Recorder>,
}

impl Printer {
    /// Print and/or record one Received line. `value` is the serialized
    /// message or error.
    fn received(&self, session: &Session, meta: Meta, value: String) {
        let key = if meta.kind == Kind::Ok { "Ok" } else { "Err" };
        let tag = serde_json::to_string(&session.addr).unwrap();
        let inner = format!("\"conn\":{},\"tag\":{tag},\"value\":{value}", session.id);
        let Some(rec) = &self.rec else {
            if !self.quiet {
                println!(
                    "Received: {{\"{key}\":{{\"recv_time\":\"{}\",{inner}}}}}",
                    now()
                );
            }
            return;
        };
        // Under the lock so seq order == recv_time order == stdout order.
        let mut buf = rec.buf.lock().unwrap();
        let (seq, t) = (buf.next, now());
        if !self.quiet {
            println!("Received: {{\"{key}\":{{\"seq\":{seq},\"recv_time\":\"{t}\",{inner}}}}}");
        }
        let json = format!(
            "{{\"seq\":{seq},\"recv_time\":\"{t}\",\"kind\":\"Received\",\"{key}\":{{{inner}}}}}"
        );
        rec.push(&mut buf, meta, json);
    }
}

impl Handler for Printer {
    fn on_message(&self, session: &Session, msg: &BmpMessage) {
        let (rtype, ph) = message_type(msg);
        let meta = Meta {
            kind: Kind::Ok,
            rtype,
            conn: session.id,
            client: Some(session.addr.remote_socket()),
            peer: ph.and_then(|p| p.address()).map(norm_ip),
            view: ph.and_then(|p| view_of(p.peer_type())),
        };
        self.received(session, meta, serde_json::to_string(msg).unwrap());
    }

    fn on_decode_error(&self, session: &Session, err: &BmpCodecDecoderError) {
        let meta = Meta {
            kind: Kind::Err,
            rtype: ERR_TYPE,
            conn: session.id,
            client: Some(session.addr.remote_socket()),
            peer: None,
            view: None,
        };
        self.received(session, meta, serde_json::to_string(err).unwrap());
    }

    fn on_event(&self, ev: &Event) {
        let body = ev.body();
        let Some(rec) = &self.rec else {
            if !self.quiet {
                println!("Event: {{{body},\"time\":\"{}\"}}", ev.time);
            }
            return;
        };
        let mut buf = rec.buf.lock().unwrap();
        let seq = buf.next;
        if !self.quiet {
            println!("Event: {{\"seq\":{seq},{body},\"time\":\"{}\"}}", ev.time);
        }
        let json = format!(
            "{{\"seq\":{seq},\"recv_time\":\"{}\",\"kind\":\"Event\",{body}}}",
            ev.time
        );
        let meta = Meta {
            kind: Kind::Event,
            rtype: ev.kind,
            conn: ev.conn,
            client: ev.remote,
            peer: None,
            view: None,
        };
        rec.push(&mut buf, meta, json);
    }

    fn status(&self) -> Option<Value> {
        let mut v = json!({ "record": self.rec.is_some(), "quiet": self.quiet });
        if let Some(rec) = &self.rec {
            let buf = rec.buf.lock().unwrap();
            v["run"] = json!(rec.run);
            v["max_records"] = json!(rec.max);
            v["records"] = json!({
                "first": buf.first(),
                "next": buf.next,
                "kept": buf.records.len(),
                "dropped": buf.dropped,
            });
        }
        Some(v)
    }
}

// ── /records API
// ──────────────────────────────────────────────────────────────

type Shared = Arc<Printer>;

/// A JSON `{"error": ...}` response; small, unlike `Response`.
struct ApiError(StatusCode, String);

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, Json(json!({ "error": self.1 }))).into_response()
    }
}

fn bad_request(msg: impl Into<String>) -> ApiError {
    ApiError(StatusCode::BAD_REQUEST, msg.into())
}

fn recorder(p: &Printer) -> Result<&Recorder, ApiError> {
    p.rec.as_ref().ok_or_else(|| {
        ApiError(
            StatusCode::CONFLICT,
            "recording is off; start print-bmp with --record".into(),
        )
    })
}

#[derive(Default)]
struct Filter {
    record_type: Option<String>,
    conn: Option<u64>,
    client: Option<ClientSpec>,
    peer: Option<IpAddr>,
    view: Option<&'static str>,
}

impl Filter {
    fn matches(&self, m: &Meta) -> bool {
        self.record_type
            .as_deref()
            .is_none_or(|t| t == m.kind.name() || t == m.rtype)
            && self.conn.is_none_or(|c| c == m.conn)
            && self
                .client
                .is_none_or(|spec| m.client.is_some_and(|a| spec.matches(a)))
            && self.peer.is_none_or(|p| m.peer == Some(p))
            && self.view.is_none_or(|v| m.view == Some(v))
    }
}

struct RecordsQuery {
    since: Option<u64>,
    limit: usize,
    wait: Option<Duration>,
    filter: Filter,
}

fn parse_query(q: &HashMap<String, String>, allow_filter: bool) -> Result<RecordsQuery, ApiError> {
    fn num<T: std::str::FromStr>(k: &str, v: &str) -> Result<T, ApiError> {
        v.parse()
            .map_err(|_| bad_request(format!("{k}={v}: not a valid number")))
    }
    let mut out = RecordsQuery {
        since: None,
        limit: DEFAULT_LIMIT,
        wait: None,
        filter: Filter::default(),
    };
    for (k, v) in q {
        match k.as_str() {
            "since" => out.since = Some(num(k, v)?),
            "limit" => out.limit = num(k, v)?,
            "wait" => {
                let secs: f64 = num(k, v)?;
                out.wait = Some(
                    Duration::try_from_secs_f64(secs)
                        .map_err(|_| bad_request(format!("wait={v}: must be >= 0")))?,
                );
            }
            "record_type" | "conn" | "client" | "peer" | "view" if !allow_filter => {
                return Err(bad_request(format!(
                    "'{k}' is a filter: use /records/filter?{k}=..."
                )));
            }
            "record_type" => {
                let t = v.to_ascii_lowercase();
                let known = [Kind::Ok, Kind::Err, Kind::Event]
                    .iter()
                    .map(|k| k.name())
                    .chain(MESSAGE_TYPES.iter().copied())
                    .chain([ERR_TYPE])
                    .chain(EVENT_TYPES.iter().copied())
                    .collect::<Vec<_>>();
                if !known.contains(&t.as_str()) {
                    return Err(bad_request(format!(
                        "record_type={v}: expected one of {}",
                        known.join(", ")
                    )));
                }
                out.filter.record_type = Some(t);
            }
            "conn" => out.filter.conn = Some(num(k, v)?),
            "client" => {
                out.filter.client = Some(ClientSpec::parse(v).ok_or_else(|| {
                    bad_request(format!("client={v}: expected <ip> or <ip>:<port>"))
                })?)
            }
            "peer" => {
                out.filter.peer =
                    Some(norm_ip(v.parse().map_err(|_| {
                        bad_request(format!("peer={v}: expected an IP address"))
                    })?))
            }
            "view" => {
                let lc = v.to_ascii_lowercase();
                out.filter.view =
                    Some(VIEWS.iter().copied().find(|x| *x == lc).ok_or_else(|| {
                        bad_request(format!("view={v}: expected one of {}", VIEWS.join(", ")))
                    })?)
            }
            _ => return Err(bad_request(format!("unknown query parameter '{k}'"))),
        }
    }
    Ok(out)
}

/// Matching records with seq >= `since` (at most `limit`), and the seq to
/// pass as `since` next time.
fn collect(buf: &Buffer, since: u64, q: &RecordsQuery) -> (Vec<Arc<Record>>, u64) {
    let first = buf.first();
    let start = since.max(first);
    if start >= buf.next || q.limit == 0 {
        return (Vec::new(), since.max(first));
    }
    let mut out = Vec::new();
    for r in buf.records.range((start - first) as usize..) {
        if q.filter.matches(&r.meta) {
            out.push(r.clone());
            if out.len() >= q.limit {
                let next = r.seq + 1;
                return (out, next);
            }
        }
    }
    // Everything up to buf.next was scanned.
    (out, buf.next)
}

async fn records(p: &Printer, q: HashMap<String, String>, allow_filter: bool) -> Response {
    let rec = match recorder(p) {
        Ok(r) => r,
        Err(e) => return e.into_response(),
    };
    let q = match parse_query(&q, allow_filter) {
        Ok(q) => q,
        Err(e) => return e.into_response(),
    };
    let deadline = q.wait.map(|w| tokio::time::Instant::now() + w);
    let mut since = q.since;
    let (out, first, next, dropped) = loop {
        let mut next_rx = rec.next_tx.subscribe();
        {
            let buf = rec.buf.lock().unwrap();
            let s = since.unwrap_or(buf.first());
            let (out, next) = collect(&buf, s, &q);
            let expired = deadline.is_none_or(|d| tokio::time::Instant::now() >= d);
            if !out.is_empty() || expired {
                break (out, buf.first(), next, buf.dropped);
            }
            // Nothing matched yet: resume the scan where this one stopped.
            since = Some(next);
            next_rx.borrow_and_update();
        }
        let _ = tokio::time::timeout_at(deadline.unwrap(), next_rx.changed()).await;
    };

    let mut body = format!(
        "{{\"run\":\"{}\",\"first\":{first},\"next\":{next},\"dropped\":{dropped}",
        rec.run
    );
    // Records the caller asked for that were already dropped.
    if let Some(s) = q.since
        && s < first
    {
        body.push_str(&format!(",\"missed\":{}", first - s));
    }
    body.push_str(",\"records\":[");
    for (i, r) in out.iter().enumerate() {
        if i > 0 {
            body.push(',');
        }
        body.push_str(&r.json);
    }
    body.push_str("]}");
    ([(header::CONTENT_TYPE, "application/json")], body).into_response()
}

async fn api_records(
    State(p): State<Shared>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    records(&p, q, false).await
}

async fn api_records_filter(
    State(p): State<Shared>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    records(&p, q, true).await
}

async fn api_records_stats(State(p): State<Shared>) -> Response {
    let rec = match recorder(&p) {
        Ok(r) => r,
        Err(e) => return e.into_response(),
    };
    let buf = rec.buf.lock().unwrap();
    let counts = |m: &BTreeMap<&'static str, Count>| -> Value {
        m.iter()
            .map(|(k, c)| {
                (
                    k.to_string(),
                    json!({ "total": c.total, "kept": c.kept, "dropped": c.total - c.kept }),
                )
            })
            .collect::<serde_json::Map<_, _>>()
            .into()
    };
    Json(json!({
        "run": rec.run,
        "first": buf.first(),
        "next": buf.next,
        "kept": buf.records.len(),
        "dropped": buf.dropped,
        "max_records": rec.max,
        "by_kind": counts(&buf.by_kind),
        "by_type": counts(&buf.by_type),
    }))
    .into_response()
}

async fn api_mark(State(p): State<Shared>) -> Response {
    match recorder(&p) {
        Ok(rec) => {
            let next = rec.buf.lock().unwrap().next;
            Json(json!({ "run": rec.run, "next": next })).into_response()
        }
        Err(e) => e.into_response(),
    }
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let cli = Cli::parse();
    common::init_tracing(cli.common.log_level);

    let printer = Arc::new(Printer {
        quiet: cli.quiet,
        rec: cli.record.then(|| Recorder::new(cli.max_records)),
    });
    if let Some(rec) = &printer.rec {
        tracing::info!("recording enabled, run id {}", rec.run);
    }
    let routes = Router::new()
        .route("/records", get(api_records))
        .route("/records/filter", get(api_records_filter))
        .route("/records/stats", get(api_records_stats))
        .route("/mark", get(api_mark))
        .with_state(printer.clone());

    let server =
        common::start("print-bmp", &cli.common, printer, EventOut::Handler, routes).await?;
    server.await??;
    Ok(())
}
