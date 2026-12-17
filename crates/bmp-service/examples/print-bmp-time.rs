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
use std::io::BufRead;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, Instant};

use clap::Parser;
use tokio::sync::Mutex;
use tower::buffer::Buffer;
use tower::{ServiceBuilder, service_fn};

use netgauze_bgp_pkt::BgpMessage;
use netgauze_bgp_pkt::path_attribute::{MpReach, PathAttributeValue};
use netgauze_bmp_pkt::{BmpMessage, BmpPeerType};
use netgauze_bmp_service::AddrInfo;
use netgauze_bmp_service::handle::BmpServerHandle;
use netgauze_bmp_service::server::{BmpRequest, BmpServer, BmpServerResponse};

#[derive(Parser)]
#[command(about = "Measure time for each BMP peer to advertise a target number of prefixes")]
struct Cli {
    /// IP address to listen on
    #[arg(short, long, default_value = "0.0.0.0")]
    address: IpAddr,

    /// TCP port to listen on
    #[arg(short, long, default_value_t = 33000)]
    port: u16,

    /// Number of BMP connections to wait for before prompting to start
    #[arg(short, long)]
    connections: usize,

    /// Target number of prefixes per peer (for the counter selected by --watch)
    #[arg(short = 'n', long)]
    prefixes: u64,

    /// Which counter to measure toward --prefixes.
    /// When omitted, all RouteMonitoring NLRI count regardless of peer type.
    /// Values: rib, adj-in-pre, adj-in-post, adj-out-pre, adj-out-post, mirror, mir-routes
    #[arg(long)]
    watch: Option<WatchCounter>,

    /// Wait for user to press Enter before starting the clock.
    /// When omitted, the clock starts as soon as all expected connections are established.
    #[arg(long)]
    prompt: bool,

    /// Print a progress table every N seconds during measurement.
    /// When omitted, no output is printed until measurement completes.
    #[arg(short, long)]
    interval: Option<u64>,
}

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
    /// Count RouteMirroring messages (one per message)
    #[value(name = "mirror")]
    Mirror,
    /// Count NLRI prefixes inside RouteMirroring BGP Updates
    #[value(name = "mir-routes")]
    MirRoutes,
}

/// Returns true when a RouteMonitoring message's peer type matches the watch filter.
/// None means no filter — all RouteMonitoring messages count.
fn peer_type_matches(watch: &Option<WatchCounter>, peer_type: BmpPeerType) -> bool {
    let Some(wc) = watch else { return true };
    match (wc, peer_type) {
        (WatchCounter::Rib, BmpPeerType::LocRibInstancePeer { .. }) => true,
        (
            WatchCounter::AdjInPre,
            BmpPeerType::GlobalInstancePeer {
                adj_rib_out: false,
                post_policy: false,
                ..
            },
        )
        | (
            WatchCounter::AdjInPre,
            BmpPeerType::RdInstancePeer {
                adj_rib_out: false,
                post_policy: false,
                ..
            },
        )
        | (
            WatchCounter::AdjInPre,
            BmpPeerType::LocalInstancePeer {
                adj_rib_out: false,
                post_policy: false,
                ..
            },
        ) => true,
        (
            WatchCounter::AdjInPost,
            BmpPeerType::GlobalInstancePeer {
                adj_rib_out: false,
                post_policy: true,
                ..
            },
        )
        | (
            WatchCounter::AdjInPost,
            BmpPeerType::RdInstancePeer {
                adj_rib_out: false,
                post_policy: true,
                ..
            },
        )
        | (
            WatchCounter::AdjInPost,
            BmpPeerType::LocalInstancePeer {
                adj_rib_out: false,
                post_policy: true,
                ..
            },
        ) => true,
        (
            WatchCounter::AdjOutPre,
            BmpPeerType::GlobalInstancePeer {
                adj_rib_out: true,
                post_policy: false,
                ..
            },
        )
        | (
            WatchCounter::AdjOutPre,
            BmpPeerType::RdInstancePeer {
                adj_rib_out: true,
                post_policy: false,
                ..
            },
        )
        | (
            WatchCounter::AdjOutPre,
            BmpPeerType::LocalInstancePeer {
                adj_rib_out: true,
                post_policy: false,
                ..
            },
        ) => true,
        (
            WatchCounter::AdjOutPost,
            BmpPeerType::GlobalInstancePeer {
                adj_rib_out: true,
                post_policy: true,
                ..
            },
        )
        | (
            WatchCounter::AdjOutPost,
            BmpPeerType::RdInstancePeer {
                adj_rib_out: true,
                post_policy: true,
                ..
            },
        )
        | (
            WatchCounter::AdjOutPost,
            BmpPeerType::LocalInstancePeer {
                adj_rib_out: true,
                post_policy: true,
                ..
            },
        ) => true,
        _ => false,
    }
}

fn peer_key(addr: AddrInfo) -> PeerKey {
    (addr.local_socket().ip(), addr.remote_socket().ip())
}

struct PeerTiming {
    /// Total advertised prefixes seen so far
    advertised: u64,
    /// Snapshot of advertised at measurement start (prompt mode: prefixes before Enter don't count)
    baseline: u64,
    /// Per-peer clock: set on first BMP message (auto) or on Enter press (prompt)
    connected_at: Option<Instant>,
    /// Elapsed since connected_at when the target prefix count was first reached
    reached_at: Option<Duration>,
}

impl PeerTiming {
    fn new() -> Self {
        Self {
            advertised: 0,
            baseline: 0,
            connected_at: None,
            reached_at: None,
        }
    }

    fn since_start(&self) -> u64 {
        self.advertised.saturating_sub(self.baseline)
    }
}

struct State {
    peers: HashMap<PeerKey, PeerTiming>,
    active_connections: HashSet<AddrInfo>,
    /// Reference time for progress display (when start_measuring was called)
    start_time: Option<Instant>,
    measuring: bool,
    /// Peers locked in at measurement start — the set we wait for
    measuring_peers: HashSet<PeerKey>,
    target_prefixes: u64,
    /// When true, start_measuring() fires automatically once expected_connections are active
    auto_start: bool,
    expected_connections: usize,
    /// Only count NLRI from this RIB type; None counts all RouteMonitoring
    watch_counter: Option<WatchCounter>,
}

impl State {
    fn new(
        target_prefixes: u64,
        auto_start: bool,
        expected_connections: usize,
        watch_counter: Option<WatchCounter>,
    ) -> Self {
        Self {
            peers: HashMap::new(),
            active_connections: HashSet::new(),
            start_time: None,
            measuring: false,
            measuring_peers: HashSet::new(),
            target_prefixes,
            auto_start,
            expected_connections,
            watch_counter,
        }
    }

    fn active_peer_keys(&self) -> HashSet<PeerKey> {
        self.active_connections
            .iter()
            .map(|a| peer_key(*a))
            .collect()
    }

    fn active_peer_count(&self) -> usize {
        self.active_peer_keys().len()
    }

    fn start_measuring(&mut self) {
        let now = Instant::now();
        self.start_time = Some(now);
        self.measuring = true;
        self.measuring_peers = self.active_peer_keys();
        for key in &self.measuring_peers {
            let t = self.peers.entry(*key).or_insert_with(PeerTiming::new);
            // prompt mode: only count prefixes received after Enter is pressed;
            //   all peers share the same clock (Enter press time)
            // auto-start mode: count all prefixes from the very beginning;
            //   each peer's clock starts when its first BMP message arrived (already set)
            t.baseline = if self.auto_start { 0 } else { t.advertised };
            if !self.auto_start {
                t.connected_at = Some(now);
            }
            t.reached_at = None;
        }
    }

    fn all_done(&self) -> bool {
        self.measuring
            && !self.measuring_peers.is_empty()
            && self
                .measuring_peers
                .iter()
                .all(|k| self.peers.get(k).is_some_and(|p| p.reached_at.is_some()))
    }

    fn elapsed(&self) -> Duration {
        self.start_time.map(|t| t.elapsed()).unwrap_or_default()
    }

    fn print_progress(&self) {
        let col_ip = 16;
        let col_n = 12;
        let col_status = 20;

        let elapsed = self.elapsed();
        let done = self
            .measuring_peers
            .iter()
            .filter(|k| self.peers.get(k).is_some_and(|p| p.reached_at.is_some()))
            .count();
        let total = self.measuring_peers.len();

        let header = format!(
            "{:<col_ip$} {:<col_ip$} {:>col_n$} {:<col_status$}",
            "Local", "Remote", "Prefixes", "Status",
        );
        let separator = "-".repeat(header.len());

        println!(
            "=== BMP Timing [{:.1}s elapsed, {done}/{total} done] ===",
            elapsed.as_secs_f64()
        );
        println!("{header}");
        println!("{separator}");

        let mut peers: Vec<_> = self
            .measuring_peers
            .iter()
            .filter_map(|k| self.peers.get(k).map(|t| (k, t)))
            .collect();
        peers.sort_by_key(|(k, _)| *k);

        for ((local_ip, remote_ip), timing) in peers {
            let status = match timing.reached_at {
                Some(d) => format!("done in {:.3}s", d.as_secs_f64()),
                None => format!("{}/{}", timing.since_start(), self.target_prefixes),
            };
            println!(
                "{:<col_ip$} {:<col_ip$} {:>col_n$} {:<col_status$}",
                local_ip.to_string(),
                remote_ip.to_string(),
                timing.since_start(),
                status,
            );
        }
        println!();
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

fn count_advertised(bgp_msg: &BgpMessage) -> u64 {
    let BgpMessage::Update(update) = bgp_msg else {
        return 0;
    };
    let mut count = update.nlri().len();
    for attr in update.path_attributes() {
        if let PathAttributeValue::MpReach(reach) = attr.value() {
            count += mp_reach_nlri_count(reach);
        }
    }
    count as u64
}

fn count_mirroring_nlri(rm: &netgauze_bmp_pkt::v3::RouteMirroringMessage) -> u64 {
    use netgauze_bmp_pkt::v3::{MirroredBgpMessage, RouteMirroringValue};
    rm.mirrored()
        .iter()
        .map(|v| match v {
            RouteMirroringValue::BgpMessage(MirroredBgpMessage::Parsed(bgp)) => {
                count_advertised(bgp)
            }
            _ => 0,
        })
        .sum()
}

fn record_message(state: &mut State, addr: AddrInfo, msg: &BmpMessage) {
    let now = Instant::now();
    state.active_connections.insert(addr);
    let key = peer_key(addr);

    // Record the per-peer connection time on the very first message from this peer.
    // This is the most accurate approximation of when the socket was established.
    {
        let t = state.peers.entry(key).or_insert_with(PeerTiming::new);
        if t.connected_at.is_none() {
            t.connected_at = Some(now);
        }
    }

    // Auto-start: fire as soon as the expected number of distinct peers are connected
    if state.auto_start
        && !state.measuring
        && state.active_peer_count() >= state.expected_connections
    {
        state.start_measuring();
    }

    let new_advertised = match msg {
        BmpMessage::V3(v) => match v {
            netgauze_bmp_pkt::v3::BmpMessageValue::RouteMonitoring(rm) => {
                if peer_type_matches(&state.watch_counter, rm.peer_header().peer_type()) {
                    count_advertised(rm.update_message())
                } else {
                    0
                }
            }
            netgauze_bmp_pkt::v3::BmpMessageValue::RouteMirroring(rm) => {
                match &state.watch_counter {
                    Some(WatchCounter::Mirror) => 1,
                    Some(WatchCounter::MirRoutes) => count_mirroring_nlri(rm),
                    _ => 0,
                }
            }
            _ => 0,
        },
        BmpMessage::V4(v) => match v {
            netgauze_bmp_pkt::v4::BmpMessageValue::RouteMonitoring(rm) => {
                if peer_type_matches(&state.watch_counter, rm.peer_header().peer_type()) {
                    count_advertised(rm.update_message())
                } else {
                    0
                }
            }
            netgauze_bmp_pkt::v4::BmpMessageValue::RouteMirroring(rm) => {
                match &state.watch_counter {
                    Some(WatchCounter::Mirror) => 1,
                    Some(WatchCounter::MirRoutes) => count_mirroring_nlri(rm),
                    _ => 0,
                }
            }
            _ => 0,
        },
    };

    // Snapshot fields that would conflict with the mutable borrow of peers
    let measuring = state.measuring;
    let is_measuring = state.measuring_peers.contains(&key);
    let target = state.target_prefixes;

    let t = state.peers.entry(key).or_insert_with(PeerTiming::new);
    t.advertised += new_advertised;

    if measuring && is_measuring && t.reached_at.is_none() && t.since_start() >= target {
        // Use this peer's own connected_at so each peer is timed independently
        if let Some(connected_at) = t.connected_at {
            t.reached_at = Some(connected_at.elapsed());
        }
    }
}

fn init_tracing() {
    // Route tracing to stderr so it doesn't interfere with result output on stdout
    let subscriber = tracing_subscriber::FmtSubscriber::builder()
        .with_max_level(tracing::Level::WARN)
        .with_writer(std::io::stderr)
        .finish();
    tracing::subscriber::set_global_default(subscriber).expect("setting default subscriber failed");
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync + 'static>> {
    let cli = Cli::parse();
    init_tracing();

    let local_socket = SocketAddr::new(cli.address, cli.port);
    let target_prefixes = cli.prefixes;
    let expected_connections = cli.connections;

    let state = Arc::new(Mutex::new(State::new(
        target_prefixes,
        !cli.prompt,
        expected_connections,
        cli.watch,
    )));

    let state_svc = state.clone();
    let svc = ServiceBuilder::new().service(service_fn(move |req: BmpRequest| {
        let state = state_svc.clone();
        async move {
            if let Ok(tagged) = &req {
                let addr = tagged.tag();
                if let Some(msg) = tagged.value() {
                    record_message(&mut *state.lock().await, addr, msg);
                } else {
                    state.lock().await.active_connections.remove(&addr);
                }
            }
            Ok::<Option<BmpServerResponse>, Infallible>(None)
        }
    }));

    let buffer_svc = Buffer::new(svc, 1000);
    let handle = BmpServerHandle::default();
    let handle_clone = handle.clone();
    tokio::spawn(async move {
        let server = BmpServer::new(local_socket, handle_clone);
        let _ = server.serve(buffer_svc).await;
    });

    // Phase 1: Wait for expected number of connections
    eprintln!("Listening on {local_socket}");
    eprintln!("Waiting for {expected_connections} BMP connection(s)...");
    loop {
        let count = state.lock().await.active_peer_count();
        if count >= expected_connections {
            break;
        }
        eprintln!("  {count}/{expected_connections} connected");
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    eprintln!("  {expected_connections}/{expected_connections} connected");

    // Phase 2: Start the clock — either via prompt or automatically
    if cli.prompt {
        eprintln!("\nPress Enter to start measuring...");
        tokio::task::spawn_blocking(|| {
            let stdin = std::io::stdin();
            let mut line = String::new();
            stdin.lock().read_line(&mut line).ok();
        })
        .await
        .ok();

        let mut s = state.lock().await;
        s.start_measuring();
        eprintln!(
            "Measuring started — waiting for {target_prefixes} prefixes on {} peer(s)...\n",
            s.measuring_peers.len()
        );
    } else {
        // Auto-start fired from inside record_message when the Nth connection arrived.
        // By the time the Phase 1 loop exits, start_time is already set.
        let s = state.lock().await;
        eprintln!(
            "Measuring started automatically — waiting for {target_prefixes} prefixes on {} peer(s)...\n",
            s.measuring_peers.len()
        );
    }

    // Phase 4: Poll until every measuring peer reaches the target.
    // Print a progress table each tick if --interval was given; otherwise wait silently.
    // A fast 100 ms done-check runs in parallel so the loop exits immediately when all
    // peers finish, without waiting for the next print-interval tick.
    match cli.interval {
        Some(secs) => {
            let mut ticker = tokio::time::interval(tokio::time::Duration::from_secs(secs));
            ticker.tick().await; // skip the immediate first tick
            loop {
                tokio::select! {
                    _ = ticker.tick() => {
                        let s = state.lock().await;
                        s.print_progress();
                        if s.all_done() {
                            break;
                        }
                    }
                    _ = async {
                        loop {
                            tokio::time::sleep(Duration::from_millis(100)).await;
                            if state.lock().await.all_done() {
                                break;
                            }
                        }
                    } => break,
                }
            }
        }
        None => loop {
            tokio::time::sleep(Duration::from_millis(100)).await;
            if state.lock().await.all_done() {
                break;
            }
        },
    }

    // Phase 5: Print the final results table to stdout
    let s = state.lock().await;
    let col_ip = 16;
    let col_n = 12;
    let col_t = 12;

    println!("\n=== Results (target: {target_prefixes} prefixes) ===");
    let header = format!(
        "{:<col_ip$} {:<col_ip$} {:>col_n$} {:>col_t$}",
        "Local", "Remote", "Prefixes", "Time (s)"
    );
    println!("{header}");
    println!("{}", "-".repeat(header.len()));

    let mut results: Vec<(&PeerKey, &PeerTiming)> = s
        .measuring_peers
        .iter()
        .filter_map(|k| s.peers.get(k).map(|t| (k, t)))
        .collect();
    results.sort_by_key(|(_, t)| t.reached_at.unwrap_or(Duration::MAX));

    for ((local_ip, remote_ip), timing) in &results {
        let time_str = timing
            .reached_at
            .map(|d| format!("{:.3}", d.as_secs_f64()))
            .unwrap_or_else(|| "N/A".to_string());
        println!(
            "{:<col_ip$} {:<col_ip$} {:>col_n$} {:>col_t$}",
            local_ip.to_string(),
            remote_ip.to_string(),
            timing.since_start(),
            time_str,
        );
    }

    let reached: Vec<Duration> = results.iter().filter_map(|(_, t)| t.reached_at).collect();
    if !reached.is_empty() {
        let avg = reached.iter().sum::<Duration>() / reached.len() as u32;
        println!("{}", "-".repeat(header.len()));
        println!(
            "{:<col_ip$} {:<col_ip$} {:>col_n$} {:>col_t$}",
            "Average",
            "",
            "",
            format!("{:.3}", avg.as_secs_f64()),
        );
    }

    Ok(())
}
