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

use std::collections::{HashMap, HashSet};
use std::convert::Infallible;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex};

use axum::{Json, Router, extract::State, routing::get};
use clap::Parser;
use serde_json::{Value, json};
use tower::{ServiceBuilder, service_fn};

use netgauze_bgp_pkt::BgpMessage;
use netgauze_bgp_pkt::path_attribute::{MpReach, MpUnreach, PathAttributeValue};
use netgauze_bgp_pkt::update::BgpUpdateMessage;
use netgauze_bmp_pkt::{BmpMessage, BmpPeerType};
use netgauze_bmp_service::AddrInfo;
use netgauze_bmp_service::handle::BmpServerHandle;
use netgauze_bmp_service::server::{BmpRequest, BmpServer, BmpServerResponse};

#[derive(Parser)]
#[command(about = "Print periodic stats of BMP messages received from BMP speakers")]
struct Cli {
    /// IP address to listen on
    #[arg(short, long, default_value = "0.0.0.0")]
    address: IpAddr,

    /// TCP port to listen on
    #[arg(short, long, default_value_t = 33000)]
    port: u16,

    /// Interval in seconds between stats prints
    #[arg(short, long, default_value_t = 10)]
    interval: u64,

    /// IP address for the REST API server (omit to disable)
    #[arg(long)]
    api_addr: Option<IpAddr>,

    /// TCP port for the REST API server
    #[arg(long, default_value_t = 3030, requires = "api_addr")]
    api_port: u16,

    /// Counter(s) to watch — exit when any active peer reaches --count.
    /// Comma-separated subset of: rib, adj-in-pre, adj-in-post, adj-out-pre, adj-out-post,
    /// mirror (Mirroring Updates), mir-routes (Mirroring Routes),
    /// rib-routes, adj-in-pre-routes, adj-in-post-routes, adj-out-pre-routes, adj-out-post-routes
    #[arg(long, value_delimiter = ',', requires = "count")]
    watch: Vec<WatchCounter>,

    /// Exit threshold used with --watch
    #[arg(long, requires = "watch")]
    count: Option<u64>,
}

// (local_ip, remote_ip) — stable across reconnects, unique per session
type PeerKey = (IpAddr, IpAddr);

#[derive(Debug, Clone, clap::ValueEnum)]
enum WatchCounter {
    #[value(name = "rib")]
    Rib,
    #[value(name = "adj-in-pre")]
    AdjInPre,
    #[value(name = "adj-in-post")]
    AdjInPost,
    #[value(name = "adj-out-pre")]
    AdjOutPre,
    #[value(name = "adj-out-post")]
    AdjOutPost,
    #[value(name = "mirror")]
    Mirror,
    #[value(name = "mir-routes")]
    MirRoutes,
    #[value(name = "rib-routes")]
    RibRoutes,
    #[value(name = "adj-in-pre-routes")]
    AdjInPreRoutes,
    #[value(name = "adj-in-post-routes")]
    AdjInPostRoutes,
    #[value(name = "adj-out-pre-routes")]
    AdjOutPreRoutes,
    #[value(name = "adj-out-post-routes")]
    AdjOutPostRoutes,
}

fn peer_key(addr: AddrInfo) -> PeerKey {
    let local_ip = addr.local_socket().ip();
    debug_assert!(
        !local_ip.is_unspecified(),
        "local_ip is 0.0.0.0 — server.rs must use tcp_stream.local_addr()"
    );
    (local_ip, addr.remote_socket().ip())
}

#[derive(Default)]
struct PeerStats {
    initiation: u64,
    termination: u64,
    peer_up: u64,
    peer_down: u64,
    // RouteMonitoring message counts split by RIB type
    rib: u64,          // LocRibInstancePeer
    adj_in_pre: u64,   // adj_rib_out=false, post_policy=false
    adj_in_post: u64,  // adj_rib_out=false, post_policy=true
    adj_out_pre: u64,  // adj_rib_out=true,  post_policy=false
    adj_out_post: u64, // adj_rib_out=true,  post_policy=true
    // NLRI prefix (route) counts per RIB type (similar to print-bmp-time count_advertised)
    rib_routes: u64,
    adj_in_pre_routes: u64,
    adj_in_post_routes: u64,
    adj_out_pre_routes: u64,
    adj_out_post_routes: u64,
    advertised: u64,
    withdrawn: u64,
    end_of_rib: u64,
    statistics_report: u64,
    route_mirroring: u64,
    mirrored_nlri: u64, // total NLRI prefixes across all RouteMirroring BGP Updates
    errors: u64,
}

impl PeerStats {
    fn get_counter(&self, counter: &WatchCounter) -> u64 {
        match counter {
            WatchCounter::Rib => self.rib,
            WatchCounter::AdjInPre => self.adj_in_pre,
            WatchCounter::AdjInPost => self.adj_in_post,
            WatchCounter::AdjOutPre => self.adj_out_pre,
            WatchCounter::AdjOutPost => self.adj_out_post,
            WatchCounter::Mirror => self.route_mirroring,
            WatchCounter::MirRoutes => self.mirrored_nlri,
            WatchCounter::RibRoutes => self.rib_routes,
            WatchCounter::AdjInPreRoutes => self.adj_in_pre_routes,
            WatchCounter::AdjInPostRoutes => self.adj_in_post_routes,
            WatchCounter::AdjOutPreRoutes => self.adj_out_pre_routes,
            WatchCounter::AdjOutPostRoutes => self.adj_out_post_routes,
        }
    }
}

#[derive(Default)]
struct Stats {
    peers: HashMap<PeerKey, PeerStats>,
    // Full AddrInfo (with ephemeral port) to track which connections are live
    active_connections: HashSet<AddrInfo>,
}

impl Stats {
    fn any_peer_reached(&self, counters: &[WatchCounter], target: u64) -> bool {
        let active = self.active_keys();
        self.peers
            .iter()
            .filter(|(key, _)| active.contains(key))
            .any(|(_, ps)| counters.iter().any(|c| ps.get_counter(c) >= target))
    }

    fn active_keys(&self) -> HashSet<PeerKey> {
        self.active_connections
            .iter()
            .map(|a| peer_key(*a))
            .collect()
    }

    fn print(&self) {
        let active = self.active_keys();
        if active.is_empty() {
            println!("=== BMP Stats (no active peers) ===");
            return;
        }

        let col_addr = 22;
        let col_init = 4;
        let col = 8;
        let col_rm = 11; // wide enough for "Adj-OutPost"

        // Prefix width: Local + Remote + Init + Term + PeerUp + PeerDn (all with separators)
        let rm_offset = col_addr + 1 + col_addr + 1 + col_init + 1 + col + 1 + col + 1 + col + 1;
        let rm_width = col_rm * 5 + 4; // 5 RouteMonitoring sub-columns

        // Gap between RouteMonitoring and Mirroring: space + Adv + Wdrn + EoR + StatsRpt
        let mid_gap = 1 + (col + 1) * 4;
        let mirroring_width = col * 2 + 1; // 2 Mirroring sub-columns (Updates + Routes)

        let section_header = format!(
            "{}{:^rm_width$}{}{:^mirroring_width$}",
            " ".repeat(rm_offset),
            "RouteMonitoring",
            " ".repeat(mid_gap),
            "Mirroring",
        );

        let header = format!(
            "{:<col_addr$} {:<col_addr$} {:>col_init$} {:>col$} {:>col$} {:>col$} \
             {:>col_rm$} {:>col_rm$} {:>col_rm$} {:>col_rm$} {:>col_rm$} \
             {:>col$} {:>col$} {:>col$} {:>col$} {:>col$} {:>col$}",
            "Local",
            "Remote",
            "Init",
            "Term",
            "PeerUp",
            "PeerDn",
            "RIB",
            "Adj-InPre",
            "Adj-InPost",
            "Adj-OutPre",
            "Adj-OutPost",
            "Adv",
            "Wdrn",
            "EoR",
            "StatsRpt",
            "Updates",
            "Routes",
        );
        let separator = "-".repeat(header.len());

        println!("=== BMP Stats ===");
        println!("{section_header}");
        println!("{header}");
        println!("{separator}");

        let mut peers: Vec<_> = self
            .peers
            .iter()
            .filter(|(key, _)| active.contains(key))
            .collect();
        peers.sort_by_key(|(key, _)| *key);

        for ((local_ip, remote_ip), s) in peers {
            println!(
                "{:<col_addr$} {:<col_addr$} {:>col_init$} {:>col$} {:>col$} {:>col$} \
                 {:>col_rm$} {:>col_rm$} {:>col_rm$} {:>col_rm$} {:>col_rm$} \
                 {:>col$} {:>col$} {:>col$} {:>col$} {:>col$} {:>col$}",
                local_ip.to_string(),
                remote_ip.to_string(),
                s.initiation,
                s.termination,
                s.peer_up,
                s.peer_down,
                s.rib,
                s.adj_in_pre,
                s.adj_in_post,
                s.adj_out_pre,
                s.adj_out_post,
                s.advertised,
                s.withdrawn,
                s.end_of_rib,
                s.statistics_report,
                s.route_mirroring,
                s.mirrored_nlri,
            );
        }
    }
}

fn mp_reach_nlri_count(reach: &MpReach) -> usize {
    match reach {
        MpReach::Ipv4Unicast { nlri, .. } => nlri.len(),
        MpReach::Ipv4Multicast { nlri, .. } => nlri.len(),
        MpReach::Ipv4NlriMplsLabels { nlri, .. } => nlri.len(),
        MpReach::Ipv4MplsVpnUnicast { nlri, .. } => nlri.len(),
        MpReach::Ipv6Unicast { nlri, .. } => nlri.len(),
        MpReach::Ipv6Multicast { nlri, .. } => nlri.len(),
        MpReach::Ipv6NlriMplsLabels { nlri, .. } => nlri.len(),
        MpReach::Ipv6MplsVpnUnicast { nlri, .. } => nlri.len(),
        MpReach::L2Evpn { nlri, .. } => nlri.len(),
        MpReach::RouteTargetMembership { nlri, .. } => nlri.len(),
        MpReach::BgpLs { nlri, .. } => nlri.len(),
        MpReach::BgpLsVpn { nlri, .. } => nlri.len(),
        MpReach::Unknown { .. } => 0,
    }
}

fn mp_unreach_nlri_count(unreach: &MpUnreach) -> usize {
    match unreach {
        MpUnreach::Ipv4Unicast { nlri } => nlri.len(),
        MpUnreach::Ipv4Multicast { nlri } => nlri.len(),
        MpUnreach::Ipv4NlriMplsLabels { nlri } => nlri.len(),
        MpUnreach::Ipv4MplsVpnUnicast { nlri } => nlri.len(),
        MpUnreach::Ipv6Unicast { nlri } => nlri.len(),
        MpUnreach::Ipv6Multicast { nlri } => nlri.len(),
        MpUnreach::Ipv6NlriMplsLabels { nlri } => nlri.len(),
        MpUnreach::Ipv6MplsVpnUnicast { nlri } => nlri.len(),
        MpUnreach::L2Evpn { nlri } => nlri.len(),
        MpUnreach::RouteTargetMembership { nlri } => nlri.len(),
        MpUnreach::BgpLs { nlri } => nlri.len(),
        MpUnreach::BgpLsVpn { nlri } => nlri.len(),
        MpUnreach::Unknown { .. } => 0,
    }
}

fn count_bgp_update_nlri(update: &BgpUpdateMessage) -> (u64, u64, bool) {
    let mut advertised = update.nlri().len();
    let mut withdrawn = update.withdraw_routes().len();
    for attr in update.path_attributes() {
        match attr.value() {
            PathAttributeValue::MpReach(reach) => advertised += mp_reach_nlri_count(reach),
            PathAttributeValue::MpUnreach(unreach) => withdrawn += mp_unreach_nlri_count(unreach),
            _ => {}
        }
    }
    let is_eor = update.end_of_rib().is_some();
    (advertised as u64, withdrawn as u64, is_eor)
}

fn count_mirroring_nlri(rm: &netgauze_bmp_pkt::v3::RouteMirroringMessage) -> u64 {
    use netgauze_bmp_pkt::v3::{MirroredBgpMessage, RouteMirroringValue};
    rm.mirrored()
        .iter()
        .map(|v| match v {
            RouteMirroringValue::BgpMessage(MirroredBgpMessage::Parsed(bgp)) => {
                if let BgpMessage::Update(update) = bgp {
                    count_bgp_update_nlri(update).0
                } else {
                    0
                }
            }
            _ => 0,
        })
        .sum()
}

fn update_route_monitoring(ps: &mut PeerStats, peer_type: BmpPeerType, bgp_msg: &BgpMessage) {
    let BgpMessage::Update(update) = bgp_msg else {
        return;
    };
    let (advertised, withdrawn, is_eor) = count_bgp_update_nlri(update);

    // EoR markers signal end-of-RIB-dump, not actual route events — count them
    // separately and do not inflate the per-type message counters.
    if is_eor {
        ps.end_of_rib += 1;
        return;
    }

    // Increment per-type RouteMonitoring message counter (non-EoR only)
    match peer_type {
        BmpPeerType::LocRibInstancePeer { .. } => ps.rib += 1,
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
        } => match (adj_rib_out, post_policy) {
            (false, false) => ps.adj_in_pre += 1,
            (false, true) => ps.adj_in_post += 1,
            (true, false) => ps.adj_out_pre += 1,
            (true, true) => ps.adj_out_post += 1,
        },
        _ => {}
    }

    ps.advertised += advertised;
    ps.withdrawn += withdrawn;

    // Accumulate per-type NLRI prefix counts
    match peer_type {
        BmpPeerType::LocRibInstancePeer { .. } => ps.rib_routes += advertised,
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
        } => match (adj_rib_out, post_policy) {
            (false, false) => ps.adj_in_pre_routes += advertised,
            (false, true) => ps.adj_in_post_routes += advertised,
            (true, false) => ps.adj_out_pre_routes += advertised,
            (true, true) => ps.adj_out_post_routes += advertised,
        },
        _ => {}
    }
}

fn record_message(stats: &mut Stats, addr: AddrInfo, msg: &BmpMessage) {
    stats.active_connections.insert(addr);
    let ps = stats.peers.entry(peer_key(addr)).or_default();
    match msg {
        BmpMessage::V3(v) => {
            use netgauze_bmp_pkt::v3::BmpMessageValue::*;
            match v {
                Initiation(_) => ps.initiation += 1,
                Termination(_) => ps.termination += 1,
                PeerUpNotification(_) => ps.peer_up += 1,
                PeerDownNotification(_) => ps.peer_down += 1,
                StatisticsReport(_) => ps.statistics_report += 1,
                RouteMirroring(rm) => {
                    ps.route_mirroring += 1;
                    ps.mirrored_nlri += count_mirroring_nlri(rm);
                }
                RouteMonitoring(rm) => {
                    update_route_monitoring(ps, rm.peer_header().peer_type(), rm.update_message())
                }
                Experimental251(_) | Experimental252(_) | Experimental253(_)
                | Experimental254(_) => {}
            }
        }
        BmpMessage::V4(v) => {
            use netgauze_bmp_pkt::v4::BmpMessageValue::*;
            match v {
                Initiation(_) => ps.initiation += 1,
                Termination(_) => ps.termination += 1,
                PeerUpNotification(_) => ps.peer_up += 1,
                PeerDownNotification(_) => ps.peer_down += 1,
                StatisticsReport(_) => ps.statistics_report += 1,
                RouteMirroring(rm) => {
                    ps.route_mirroring += 1;
                    ps.mirrored_nlri += count_mirroring_nlri(rm);
                }
                RouteMonitoring(rm) => {
                    update_route_monitoring(ps, rm.peer_header().peer_type(), rm.update_message())
                }
                Experimental251(_) | Experimental252(_) | Experimental253(_)
                | Experimental254(_) => {}
            }
        }
    }
}

// ── REST API ──────────────────────────────────────────────────────────────────

type SharedStats = Arc<Mutex<Stats>>;

/// Build a JSON array of per-station entries for one RIB type.
/// `msgs` selects the RM-message counter; `pfx` selects the NLRI-prefix counter.
fn rib_json(
    stats: &Stats,
    msgs: impl Fn(&PeerStats) -> u64,
    pfx: impl Fn(&PeerStats) -> u64,
) -> Value {
    let active = stats.active_keys();
    let mut peers: Vec<_> = stats
        .peers
        .iter()
        .filter(|(k, _)| active.contains(*k))
        .collect();
    peers.sort_by(|(a, _), (b, _)| a.cmp(b));
    json!(
        peers
            .iter()
            .map(|((local, remote), ps)| json!({
                "local_ip":  local.to_string(),
                "remote_ip": remote.to_string(),
                "updates":   msgs(ps),
                "prefixes":  pfx(ps),
            }))
            .collect::<Vec<_>>()
    )
}

async fn api_locrib(State(s): State<SharedStats>) -> Json<Value> {
    let g = s.lock().unwrap();
    Json(rib_json(&g, |ps| ps.rib, |ps| ps.rib_routes))
}

async fn api_adj_in_pre(State(s): State<SharedStats>) -> Json<Value> {
    let g = s.lock().unwrap();
    Json(rib_json(&g, |ps| ps.adj_in_pre, |ps| ps.adj_in_pre_routes))
}

async fn api_adj_in_post(State(s): State<SharedStats>) -> Json<Value> {
    let g = s.lock().unwrap();
    Json(rib_json(
        &g,
        |ps| ps.adj_in_post,
        |ps| ps.adj_in_post_routes,
    ))
}

async fn api_adj_out_pre(State(s): State<SharedStats>) -> Json<Value> {
    let g = s.lock().unwrap();
    Json(rib_json(
        &g,
        |ps| ps.adj_out_pre,
        |ps| ps.adj_out_pre_routes,
    ))
}

async fn api_adj_out_post(State(s): State<SharedStats>) -> Json<Value> {
    let g = s.lock().unwrap();
    Json(rib_json(
        &g,
        |ps| ps.adj_out_post,
        |ps| ps.adj_out_post_routes,
    ))
}

async fn api_mirror(State(s): State<SharedStats>) -> Json<Value> {
    let g = s.lock().unwrap();
    let active = g.active_keys();
    let mut peers: Vec<_> = g
        .peers
        .iter()
        .filter(|(k, _)| active.contains(*k))
        .collect();
    peers.sort_by(|(a, _), (b, _)| a.cmp(b));
    Json(json!(
        peers
            .iter()
            .map(|((local, remote), ps)| json!({
                "local_ip":  local.to_string(),
                "remote_ip": remote.to_string(),
                "updates":   ps.route_mirroring,
                "routes":    ps.mirrored_nlri,
            }))
            .collect::<Vec<_>>()
    ))
}

fn init_tracing() {
    let subscriber = tracing_subscriber::FmtSubscriber::builder()
        .with_max_level(tracing::Level::INFO)
        .finish();
    tracing::subscriber::set_global_default(subscriber).expect("setting default subscriber failed");
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync + 'static>> {
    let cli = Cli::parse();
    init_tracing();

    let local_socket = SocketAddr::new(cli.address, cli.port);
    let watch_counters = cli.watch.clone();
    let watch_count = cli.count;
    let stats = Arc::new(Mutex::new(Stats::default()));

    let stats_svc = stats.clone();
    // No Tower Buffer — each connection task runs its own clone of this service
    // concurrently. The std::sync::Mutex is held only for a brief integer update
    // (never across an await point), so contention across 10 sessions is minimal.
    let bmp_svc = ServiceBuilder::new().service(service_fn(move |req: BmpRequest| {
        let stats = stats_svc.clone();
        async move {
            if let Ok(tagged) = &req {
                let addr = tagged.tag();
                if let Some(msg) = tagged.value() {
                    let mut s = stats.lock().unwrap();
                    record_message(&mut s, addr, msg);
                } else {
                    // None signals the TCP connection was closed
                    stats.lock().unwrap().active_connections.remove(&addr);
                }
            } else if let Err(tagged) = &req {
                stats
                    .lock()
                    .unwrap()
                    .peers
                    .entry(peer_key(tagged.tag()))
                    .or_default()
                    .errors += 1;
            }
            Ok::<Option<BmpServerResponse>, Infallible>(None)
        }
    }));

    let done = Arc::new(tokio::sync::Notify::new());
    let done_printer = done.clone();
    let stats_printer = stats.clone();
    let interval_secs = cli.interval;
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(tokio::time::Duration::from_secs(interval_secs));
        ticker.tick().await; // skip the immediate first tick
        loop {
            ticker.tick().await;
            let s = stats_printer.lock().unwrap();
            s.print();
            if let Some(target) = watch_count {
                if s.any_peer_reached(&watch_counters, target) {
                    done_printer.notify_one();
                    break;
                }
            }
        }
    });

    if let Some(api_ip) = cli.api_addr {
        let api_socket = SocketAddr::new(api_ip, cli.api_port);
        let api_stats = stats.clone();
        tokio::spawn(async move {
            let app = Router::new()
                .route("/locrib", get(api_locrib))
                .route("/adj-rib-in-pre", get(api_adj_in_pre))
                .route("/adj-rib-in-post", get(api_adj_in_post))
                .route("/adj-rib-out-pre", get(api_adj_out_pre))
                .route("/adj-rib-out-post", get(api_adj_out_post))
                .route("/mirror", get(api_mirror))
                .with_state(api_stats);
            let listener = tokio::net::TcpListener::bind(api_socket)
                .await
                .expect("REST API: bind failed");
            tracing::info!("REST API listening on {api_socket}");
            axum::serve(listener, app)
                .await
                .expect("REST API server error");
        });
    }

    let handle = BmpServerHandle::default();
    let handle_clone = handle.clone();
    let server_handle = tokio::spawn(async move {
        let server = BmpServer::new(local_socket, handle_clone);
        let _ = server.serve(bmp_svc).await;
    });

    if watch_count.is_some() {
        tokio::select! {
            _ = done.notified() => {},
            _ = server_handle => {},
        }
    } else {
        let (_server_ret,) = tokio::join!(server_handle);
    }
    Ok(())
}
