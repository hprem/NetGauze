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

use std::collections::{HashMap, HashSet, VecDeque};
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
use tokio_util::sync::CancellationToken;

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

// ── Record metadata (for /records/filter and /records/stats) ─────────────────

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
enum Kind {
    Ok,
    Err,
    Event,
}

impl Kind {
    const ALL: [Kind; 3] = [Kind::Ok, Kind::Err, Kind::Event];

    const fn name(self) -> &'static str {
        match self {
            Kind::Ok => "ok",
            Kind::Err => "err",
            Kind::Event => "event",
        }
    }
}

/// Record types: BMP message types, decode errors and connection events.
/// Stored per record as an index into this table.
const TYPES: &[&str] = &[
    "initiation",
    "termination",
    "peer_up",
    "peer_down",
    "route_monitoring",
    "route_mirroring",
    "statistics",
    "experimental",
    "decode_error",
    "connected",
    "closed",
    "connect_failed",
    "paused",
    "resumed",
    "other",
];
const N_TYPES: usize = TYPES.len();
const ERR_TYPE: &str = "decode_error";

fn type_id(name: &str) -> u8 {
    TYPES.iter().position(|t| *t == name).unwrap_or(N_TYPES - 1) as u8
}

const VIEWS: &[&str] = &[
    "loc-rib",
    "adj-rib-in-pre",
    "adj-rib-in-post",
    "adj-rib-out-pre",
    "adj-rib-out-post",
];
const NO_VIEW: u8 = u8::MAX;
const NO_PEER: u32 = u32::MAX;

/// What the output code knows about a new record.
struct Info {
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

/// Per-record index entry, kept uncompressed so filters never decompress:
/// 16 bytes. The client address is looked up by `conn`, the peer address by
/// its index in `Buffer::peers`.
#[derive(Clone, Copy)]
struct Meta {
    conn: u64,
    peer: u32,
    kind: Kind,
    rtype: u8,
    view: u8,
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
//
// Record JSON is appended to an open block. Once the block holds
// BLOCK_BYTES it is sealed and compressed with zstd on a blocking thread, so
// sessions never wait on compression. The newest records (the open block) stay
// uncompressed, which keeps tail reads and long-polls cheap.

/// Seal and compress a block once it holds this much JSON.
const BLOCK_BYTES: usize = 1 << 20;
const ZSTD_LEVEL: i32 = 1;

enum Data {
    /// Still being appended to (always the last block)
    Open(Vec<u8>),
    /// Sealed; compression pending, or skipped because it didn't help
    Raw(Arc<[u8]>),
    Zstd(Arc<[u8]>),
}

struct Block {
    first_seq: u64,
    /// End offset of each record in the uncompressed data
    ends: Vec<u32>,
    data: Data,
}

impl Block {
    fn end_seq(&self) -> u64 {
        self.first_seq + self.ends.len() as u64
    }

    fn raw_len(&self) -> usize {
        self.ends.last().map_or(0, |e| *e as usize)
    }

    fn stored_len(&self) -> usize {
        match &self.data {
            Data::Open(v) => v.capacity(),
            Data::Raw(d) | Data::Zstd(d) => d.len(),
        }
    }

    /// Byte range of record `seq` in the uncompressed data.
    fn range(&self, seq: u64) -> (u32, u32) {
        let i = (seq - self.first_seq) as usize;
        (if i == 0 { 0 } else { self.ends[i - 1] }, self.ends[i])
    }
}

#[derive(Default, Clone, Copy)]
struct Count {
    total: u64,
    kept: u64,
}

#[derive(Default)]
struct Buffer {
    /// One entry per kept record; metas[0] is seq `first()`
    metas: VecDeque<Meta>,
    blocks: VecDeque<Block>,
    /// Sequence number of the next record
    next: u64,
    dropped: u64,
    by_kind: [Count; 3],
    by_type: [Count; N_TYPES],
    /// conn id -> BMP speaker address
    clients: HashMap<u64, SocketAddr>,
    peers: Vec<IpAddr>,
    peer_ids: HashMap<IpAddr, u32>,
}

impl Buffer {
    /// Oldest kept sequence number (== next when empty)
    fn first(&self) -> u64 {
        self.next - self.metas.len() as u64
    }

    fn peer_id(&mut self, ip: IpAddr) -> u32 {
        if let Some(id) = self.peer_ids.get(&ip) {
            return *id;
        }
        let id = self.peers.len() as u32;
        self.peers.push(ip);
        self.peer_ids.insert(ip, id);
        id
    }

    fn memory_json(&self) -> Value {
        let (mut raw, mut stored, mut index) = (0usize, 0usize, 0usize);
        let (mut open, mut pending, mut compressed) = (0, 0, 0);
        for b in &self.blocks {
            raw += b.raw_len();
            stored += b.stored_len();
            index += b.ends.capacity() * size_of::<u32>();
            match b.data {
                Data::Open(_) => open += 1,
                Data::Raw(_) => pending += 1,
                Data::Zstd(_) => compressed += 1,
            }
        }
        index += self.metas.capacity() * size_of::<Meta>();
        json!({
            "json_bytes": raw,
            "stored_bytes": stored,
            "index_bytes": index,
            "ratio": if stored + index > 0 {
                (raw as f64 / (stored + index) as f64 * 10.0).round() / 10.0
            } else {
                0.0
            },
            "blocks": { "open": open, "uncompressed": pending, "compressed": compressed },
        })
    }
}

struct Recorder {
    run: String,
    max: Option<usize>,
    buf: Arc<Mutex<Buffer>>,
    /// Carries `Buffer::next`; /records?wait= waits on it.
    next_tx: watch::Sender<u64>,
    /// Cancelled at shutdown: long-polls return what they have right away.
    stop: CancellationToken,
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
            buf: Arc::new(Mutex::new(Buffer::default())),
            next_tx: watch::channel(0).0,
            stop: CancellationToken::new(),
        }
    }

    /// Append a record; the caller holds the lock and has used `buf.next` as
    /// its seq.
    fn push(&self, buf: &mut Buffer, info: Info, json: String) {
        let seq = buf.next;
        if let Some(c) = info.client {
            buf.clients.entry(info.conn).or_insert(c);
        }
        let meta = Meta {
            conn: info.conn,
            peer: info.peer.map_or(NO_PEER, |ip| buf.peer_id(ip)),
            kind: info.kind,
            rtype: type_id(info.rtype),
            view: info
                .view
                .and_then(|v| VIEWS.iter().position(|x| *x == v))
                .map_or(NO_VIEW, |i| i as u8),
        };
        for c in [
            &mut buf.by_kind[meta.kind as usize],
            &mut buf.by_type[meta.rtype as usize],
        ] {
            c.total += 1;
            c.kept += 1;
        }
        buf.metas.push_back(meta);

        if !matches!(
            buf.blocks.back(),
            Some(Block {
                data: Data::Open(_),
                ..
            })
        ) {
            buf.blocks.push_back(Block {
                first_seq: seq,
                ends: Vec::new(),
                data: Data::Open(Vec::with_capacity(BLOCK_BYTES + BLOCK_BYTES / 8)),
            });
        }
        let block = buf.blocks.back_mut().unwrap();
        let Data::Open(data) = &mut block.data else {
            unreachable!("the last block is open")
        };
        data.extend_from_slice(json.as_bytes());
        block.ends.push(data.len() as u32);
        if data.len() >= BLOCK_BYTES {
            self.seal(block);
        }
        buf.next += 1;

        if let Some(max) = self.max {
            while buf.metas.len() > max {
                let old = buf.metas.pop_front().unwrap();
                buf.by_kind[old.kind as usize].kept -= 1;
                buf.by_type[old.rtype as usize].kept -= 1;
                if buf.dropped == 0 {
                    tracing::warn!(
                        "--max-records {max} reached: dropping the oldest records \
                         (see /records/stats)"
                    );
                }
                buf.dropped += 1;
            }
            // Free blocks whose records have all been dropped.
            let first = buf.first();
            while buf.blocks.front().is_some_and(|b| b.end_seq() <= first) {
                buf.blocks.pop_front();
            }
        }
        self.next_tx.send_replace(buf.next);
    }

    /// Seal the open block and compress it in the background.
    fn seal(&self, block: &mut Block) {
        let Data::Open(data) = &mut block.data else {
            return;
        };
        let raw: Arc<[u8]> = Arc::from(std::mem::take(data));
        block.data = Data::Raw(raw.clone());
        let first_seq = block.first_seq;
        let shared = self.buf.clone();
        tokio::task::spawn_blocking(move || {
            let z = match zstd::bulk::compress(&raw, ZSTD_LEVEL) {
                Ok(z) if z.len() < raw.len() => z,
                Ok(_) => return, // incompressible: keep it raw
                Err(e) => {
                    tracing::warn!("record block compression failed: {e}");
                    return;
                }
            };
            let mut buf = shared.lock().unwrap();
            // The block may have been dropped (--max-records) meanwhile.
            if let Ok(i) = buf.blocks.binary_search_by_key(&first_seq, |b| b.first_seq) {
                buf.blocks[i].data = Data::Zstd(z.into());
            }
        });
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
    fn received(&self, session: &Session, meta: Info, value: String) {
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
        let meta = Info {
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
        let meta = Info {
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
        let meta = Info {
            kind: Kind::Event,
            rtype: ev.kind,
            conn: ev.conn,
            client: ev.remote,
            peer: None,
            view: None,
        };
        rec.push(&mut buf, meta, json);
    }

    fn on_shutdown(&self) {
        if let Some(rec) = &self.rec {
            rec.stop.cancel();
        }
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
                "kept": buf.metas.len(),
                "dropped": buf.dropped,
                "memory": buf.memory_json(),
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
    view: Option<u8>,
}

/// A Filter translated to the compact per-record fields of one Buffer.
struct Resolved {
    kind: Option<Kind>,
    rtype: Option<u8>,
    conn: Option<u64>,
    /// Connections whose client matches the `client` filter
    conns: Option<HashSet<u64>>,
    peer: Option<u32>,
    view: Option<u8>,
    /// A filter value never seen in this buffer (e.g. an unknown peer)
    none: bool,
}

impl Filter {
    fn resolve(&self, buf: &Buffer) -> Resolved {
        let (mut kind, mut rtype) = (None, None);
        if let Some(t) = &self.record_type {
            match Kind::ALL.iter().find(|k| k.name() == t) {
                Some(k) => kind = Some(*k),
                None => rtype = Some(type_id(t)),
            }
        }
        let peer = self.peer.map(|ip| buf.peer_ids.get(&ip).copied());
        Resolved {
            kind,
            rtype,
            conn: self.conn,
            conns: self.client.map(|spec| {
                buf.clients
                    .iter()
                    .filter(|(_, a)| spec.matches(**a))
                    .map(|(c, _)| *c)
                    .collect()
            }),
            peer: peer.flatten(),
            view: self.view,
            none: peer.is_some_and(|p| p.is_none()),
        }
    }
}

impl Resolved {
    fn matches(&self, m: &Meta) -> bool {
        self.kind.is_none_or(|k| k == m.kind)
            && self.rtype.is_none_or(|t| t == m.rtype)
            && self.conn.is_none_or(|c| c == m.conn)
            && self.conns.as_ref().is_none_or(|s| s.contains(&m.conn))
            && self.peer.is_none_or(|p| p == m.peer)
            && self.view.is_none_or(|v| v == m.view)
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
                let known = Kind::ALL
                    .iter()
                    .map(|k| k.name())
                    .chain(TYPES[..N_TYPES - 1].iter().copied())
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
                out.filter.view = Some(VIEWS.iter().position(|x| *x == lc).ok_or_else(|| {
                    bad_request(format!("view={v}: expected one of {}", VIEWS.join(", ")))
                })? as u8)
            }
            _ => return Err(bad_request(format!("unknown query parameter '{k}'"))),
        }
    }
    Ok(out)
}

/// The selected records of one block, taken out from under the lock.
struct Chunk {
    data: ChunkData,
    /// Byte ranges of the selected records within the (uncompressed) data
    ranges: Vec<(u32, u32)>,
}

enum ChunkData {
    Plain(Arc<[u8]>),
    /// Copied from the open block, rebased to start at 0
    Copied(Vec<u8>),
    Zstd {
        data: Arc<[u8]>,
        raw_len: usize,
    },
}

/// Select matching records with seq >= `since` (at most `limit`). Returns
/// them as chunks to be decoded outside the lock, their count, and the seq
/// to pass as `since` next time.
fn collect(buf: &Buffer, since: u64, q: &RecordsQuery) -> (Vec<Chunk>, usize, u64) {
    let first = buf.first();
    let start = since.max(first);
    let filter = q.filter.resolve(buf);
    if start >= buf.next || q.limit == 0 {
        return (Vec::new(), 0, start);
    }
    if filter.none {
        // Nothing can match (e.g. a peer never seen): skip everything kept.
        return (Vec::new(), 0, buf.next);
    }
    let mut picked: Vec<(usize, Vec<(u32, u32)>)> = Vec::new();
    let mut count = 0;
    let mut bi = buf.blocks.partition_point(|b| b.end_seq() <= start);
    let mut next = buf.next;
    for (i, m) in buf.metas.range((start - first) as usize..).enumerate() {
        if !filter.matches(m) {
            continue;
        }
        let seq = start + i as u64;
        while buf.blocks[bi].end_seq() <= seq {
            bi += 1;
        }
        let range = buf.blocks[bi].range(seq);
        match picked.last_mut() {
            Some((b, ranges)) if *b == bi => ranges.push(range),
            _ => picked.push((bi, vec![range])),
        }
        count += 1;
        if count >= q.limit {
            next = seq + 1;
            break;
        }
    }
    let chunks = picked
        .into_iter()
        .map(|(bi, ranges)| {
            let block = &buf.blocks[bi];
            match &block.data {
                Data::Open(v) => {
                    // Copy just the span covering the selected records.
                    let (lo, hi) = (ranges[0].0, ranges.last().unwrap().1);
                    Chunk {
                        data: ChunkData::Copied(v[lo as usize..hi as usize].to_vec()),
                        ranges: ranges.iter().map(|(s, e)| (s - lo, e - lo)).collect(),
                    }
                }
                Data::Raw(d) => Chunk {
                    data: ChunkData::Plain(d.clone()),
                    ranges,
                },
                Data::Zstd(d) => Chunk {
                    data: ChunkData::Zstd {
                        data: d.clone(),
                        raw_len: block.raw_len(),
                    },
                    ranges,
                },
            }
        })
        .collect();
    (chunks, count, next)
}

/// Decompress what's needed and join the records into `body`.
fn append_records(body: &mut Vec<u8>, chunks: &[Chunk]) -> std::io::Result<()> {
    let mut first = true;
    for c in chunks {
        let unpacked;
        let data: &[u8] = match &c.data {
            ChunkData::Plain(d) => d,
            ChunkData::Copied(v) => v,
            ChunkData::Zstd { data, raw_len } => {
                unpacked = zstd::bulk::decompress(data, *raw_len)?;
                &unpacked
            }
        };
        for (s, e) in &c.ranges {
            if !first {
                body.push(b',');
            }
            first = false;
            body.extend_from_slice(&data[*s as usize..*e as usize]);
        }
    }
    Ok(())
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
    let (chunks, first, next, dropped) = loop {
        let mut next_rx = rec.next_tx.subscribe();
        {
            let buf = rec.buf.lock().unwrap();
            let s = since.unwrap_or(buf.first());
            let (chunks, count, next) = collect(&buf, s, &q);
            let expired = deadline.is_none_or(|d| tokio::time::Instant::now() >= d)
                || rec.stop.is_cancelled();
            if count > 0 || expired {
                break (chunks, buf.first(), next, buf.dropped);
            }
            // Nothing matched yet: resume the scan where this one stopped.
            since = Some(next);
            next_rx.borrow_and_update();
        }
        tokio::select! {
            _ = tokio::time::timeout_at(deadline.unwrap(), next_rx.changed()) => {}
            _ = rec.stop.cancelled() => {}
        }
    };

    let mut head = format!(
        "{{\"run\":\"{}\",\"first\":{first},\"next\":{next},\"dropped\":{dropped}",
        rec.run
    );
    // Records the caller asked for that were already dropped.
    if let Some(s) = q.since
        && s < first
    {
        head.push_str(&format!(",\"missed\":{}", first - s));
    }
    head.push_str(",\"records\":[");
    // Decompression can take a while for a sparse filter over many blocks:
    // keep it off the async workers.
    let body = tokio::task::spawn_blocking(move || {
        let mut body = head.into_bytes();
        append_records(&mut body, &chunks)?;
        body.extend_from_slice(b"]}");
        Ok::<_, std::io::Error>(body)
    })
    .await;
    match body {
        Ok(Ok(body)) => ([(header::CONTENT_TYPE, "application/json")], body).into_response(),
        Ok(Err(e)) => ApiError(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("record decompression failed: {e}"),
        )
        .into_response(),
        Err(e) => ApiError(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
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
    let counts = |names: &mut dyn Iterator<Item = &'static str>, c: &[Count]| -> Value {
        names
            .zip(c)
            .filter(|(_, c)| c.total > 0)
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
        "kept": buf.metas.len(),
        "dropped": buf.dropped,
        "max_records": rec.max,
        "by_kind": counts(&mut Kind::ALL.iter().map(|k| k.name()), &buf.by_kind),
        "by_type": counts(&mut TYPES.iter().copied(), &buf.by_type),
        "memory": buf.memory_json(),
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

    let mut server =
        common::start("print-bmp", &cli.common, printer, EventOut::Handler, routes).await?;
    // Returns after POST /shutdown or a signal, once every session is closed.
    server.wait().await?;
    std::io::Write::flush(&mut std::io::stdout())?;
    Ok(())
}
