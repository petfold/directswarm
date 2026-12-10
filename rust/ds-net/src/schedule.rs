//! M5 — the multi-connection settled scheduler, rebuilt around the
//! constants the probe-growth experiment measured (2026-08-23).
//!
//! N storer connections run as independent actors, each owning its own
//! libp2p swarm and poller (the M4-cont fix — a shared swarm serialized
//! all stream I/O and did not scale), dialed in parallel. What M5
//! changes:
//!
//! 1. **Live-threshold pacing.** Each connection PARSES pricing
//!    announcements (M4 drained them) and paces against the live
//!    threshold T. Bee grows T with settled volume (+lightRefreshRate
//!    per checkpoint, verified in source and live) and re-announces
//!    upgrades mid-connection, so throughput rises as we pay.
//! 2. **λ-aware exposure control** (the probe's ceiling algorithm):
//!    bee's worst-case ledger view — our mirror debt + reserved +
//!    cheques emitted within the validation window — is kept
//!    ≤ 1.05 × T, safely under bee's 1.25 × T disconnect limit.
//!    λ (per-peer cheque-validation latency) comes from the persisted
//!    peer-state cache, or is measured inline once on first contact
//!    (sweep cheque + small pseudosettle probes), or defaults
//!    conservatively.
//! 3. **Threshold-aware mirror.** ant's `Accounting` hard-caps debt at
//!    the FRESH light disconnect limit, silently re-capping grown
//!    connections to free-tier pacing (found live in the pilot);
//!    replaced by [`crate::growth::Mirror`] bounded by the live gates.
//! 4. **Work-stealing.** Chunks live in shared per-neighborhood buckets
//!    (first `depth` bits); every connection covering a bucket pulls
//!    from it, so a slow or dead connection's work is picked up by its
//!    neighbors instead of straggling (M4's static queues were
//!    straggler-dominated).
//! 5. **Selection by earned trust.** Storers are ranked per bucket by
//!    measured λ class, last-known threshold, then RTT — slow
//!    validators are deprioritized, never refused.
//!
//! Chunks no connection covers fall back to the local bee's forwarding
//! retrieval (invariant 4). Fetched chunks land in the on-disk
//! [`ChunkStore`]; the caller reassembles + byte-verifies with the M1
//! joiner over [`crate::store::StoreFetcher`].

use ant_retrieval::accounting::Accounting;
use ant_retrieval::retrieve_chunk;
use anyhow::{anyhow, Result};
use ds_core::TopologyCache;
use libp2p::swarm::SwarmEvent;
use libp2p::{dns, identify, noise, ping, tcp, yamux};
use libp2p::{Multiaddr, PeerId, SwarmBuilder};
use libp2p_stream::{Behaviour as StreamBehaviour, Control};
use primitive_types::U256;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch};

use crate::bee_api::BeeApiFetcher;
use crate::direct::{
    adopt_observed_addr, emit_settlement_cheque, handshake_with_fallback_raw, mount_sinks,
    read_chequebook_issuable_raw, ChequeEmit,
};
use crate::growth::{refresh_probe, Mirror};
use crate::identity::Identity;
use crate::peerstate::PeerStateStore;
use crate::store::ChunkStore;

const REFRESH_MIN_INTERVAL: Duration = Duration::from_millis(1100);
const TICK: Duration = Duration::from_millis(50);
const DIAL_TIMEOUT: Duration = Duration::from_secs(20);
const POST_HANDSHAKE_SETTLE: Duration = Duration::from_secs(2);
/// Fresh light-peer threshold — the floor before any announcement.
const DEFAULT_THRESHOLD: u64 = 1_350_000;
/// λ for peers never measured when inline measurement is off: above
/// the fast cohort (≤1.5 s measured on 10/11 storers) with margin.
const DEFAULT_LAMBDA_MS: u64 = 3_000;
/// λ clamp range; a probe timeout maps to the slow end.
const LAMBDA_MIN_MS: u64 = 800;
const LAMBDA_MAX_MS: u64 = 25_000;
/// Cheque cadence floor (stream setup + signature are not free).
const CHEQUE_MIN_INTERVAL: Duration = Duration::from_millis(500);
/// λ-probe parameters (see `growth.rs` for the mechanism).
const LAMBDA_PROBE_INTERVAL: Duration = Duration::from_millis(1150);
const LAMBDA_PROBE_UNITS: u64 = 50_000;
const LAMBDA_PROBE_TIMEOUT: Duration = Duration::from_secs(25);
/// Exchange-rate fallback for spend projection before the first cheque.
const DEFAULT_RATE: u64 = 100_000;
/// Per-chunk price assumed before the first chunk of a bucket is
/// priced: a depth-9 neighbour's price for a chunk at proximity 9.
const DEFAULT_CHUNK_PRICE: u64 = 230_000;
/// One prepay slice, in chunks: the most a connection pays ahead.
const PREPAY_SLICE_CHUNKS: u64 = 250;
/// A connection that already holds credit tops up only when it is
/// short by more than this many chunks (no dust cheques).
const PREPAY_TOPUP_MIN_CHUNKS: u64 = 10;

#[derive(Debug, Clone)]
#[allow(clippy::struct_excessive_bools)] // independent feature switches
pub struct ScheduleOptions {
    pub network_id: u64,
    pub chain_id: u64,
    pub chequebook: [u8; 20],
    pub rpc_url: String,
    pub ledger_path: std::path::PathBuf,
    pub bee_url: String,
    pub store_base: std::path::PathBuf,
    /// Persisted per-peer settlement state (threshold, λ, volume).
    pub peerstate_path: std::path::PathBuf,
    /// Target number of concurrent storer connections.
    pub connections: usize,
    /// Per-connection pipeline depth (etiquette cap 32).
    pub start_depth: usize,
    pub max_depth: usize,
    /// Neighborhood depth for storer↔chunk matching and work buckets.
    pub depth: u8,
    /// Global cheque spend cap in PLUR (safety budget). Enforced at
    /// emit AND projected at the fetch gate so the final sweep always
    /// has room (the M2 lesson).
    pub max_issue_plur: u64,
    /// Measure λ inline on first contact with an unknown peer (one
    /// sweep cheque + small probes, ~5–30 s once per peer, persisted).
    pub measure_lambda: bool,
    /// Storers per bucket (≥1). At 1 a slow storer finishes its bucket
    /// alone (tier-1 measured: one fresh-threshold straggler held a
    /// 20-conn run's wall clock for 25 min); at 2+ the shared bucket
    /// lets fast siblings steal the tail.
    pub redundancy: usize,
    /// Measurement mode: drop chunks no connection covers instead of
    /// sending them to the bee fallback, so the reported throughput is
    /// the direct plane's alone.
    pub direct_only: bool,
    /// Prepay-first settlement: one up-front cheque per storer sized to
    /// a slice of its assigned bucket, topped up at a low-water mark,
    /// converging to the exact consumed amount. Bee books over-payment
    /// as our surplus and serves against it without engaging the
    /// threshold/validation throttle (measured 2× per connection, and
    /// it removes per-cheque pacing entirely). The surplus lasts only
    /// as long as the connection: bee zeroes a peer's balance and
    /// surplus at every connect, so what is unconsumed when a
    /// connection closes is forfeited.
    pub prepay: bool,
    /// Wind the run down when the direct plane trickles: if fewer than
    /// 40 chunks landed in the last 20 s (after a 60 s grace), actors
    /// sweep + exit gracefully and the leftovers go to the fallback /
    /// next pass. Kills the slow-validator tail without stranding debt
    /// (unlike an external timeout kill).
    pub stall_exit: bool,
}

#[derive(Debug, Default)]
pub struct ScheduleReport {
    pub connections_opened: usize,
    pub chunks_total: usize,
    pub chunks_from_direct: u64,
    pub chunks_from_fallback: u64,
    pub chunks_dropped_uncovered: u64,
    pub chunks_failed: u64,
    pub direct_bytes: u64,
    pub fallback_bytes: u64,
    pub wall: Duration,
    pub cheques_issued: u64,
    pub cheque_plur: u128,
    pub refresh_units: u64,
    pub residual_debt_units: u64,
    /// Units prepaid and unconsumed on connections that then closed:
    /// paid and lost (bee zeroes our surplus at the next connect).
    pub surplus_forfeited_units: u64,
    /// Units prepaid and unconsumed on connections this fetch parked in
    /// the warm pool. The next fetch over the same live connection
    /// starts with them; they are forfeited when it closes.
    pub surplus_kept_units: u64,
    /// Storers we tried and never got a usable connection to.
    pub setup_failures: SetupFailures,
    /// Connections whose end-of-run zero-debt was confirmed by the
    /// PEER (pseudosettle probe ACK == 0).
    pub zero_confirmed_conns: u64,
    /// λ measured inline this run (new peers learned).
    pub lambdas_measured: u64,
    pub errors: Vec<String>,
}

impl ScheduleReport {
    /// Direct-plane aggregate throughput — the scaling metric.
    #[must_use]
    #[allow(clippy::cast_precision_loss)]
    pub fn direct_mbps(&self) -> f64 {
        let s = self.wall.as_secs_f64();
        if s > 0.0 {
            self.direct_bytes as f64 / 1e6 / s
        } else {
            0.0
        }
    }

    /// Total (direct + fallback) throughput.
    #[must_use]
    #[allow(clippy::cast_precision_loss)]
    pub fn total_mbps(&self) -> f64 {
        let s = self.wall.as_secs_f64();
        if s > 0.0 {
            (self.direct_bytes + self.fallback_bytes) as f64 / 1e6 / s
        } else {
            0.0
        }
    }
}

/// Why a selected storer never became a usable connection.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct SetupFailures {
    /// No dialable address, or the dial failed or timed out.
    pub dial: u64,
    /// Connected, but the Swarm handshake failed or timed out.
    pub handshake: u64,
    /// Handshake fine, but another node than the topology cache
    /// promised answered at that address.
    pub overlay_mismatch: u64,
}

impl SetupFailures {
    #[must_use]
    pub fn total(&self) -> u64 {
        self.dial + self.handshake + self.overlay_mismatch
    }
}

/// The run-wide tally behind [`SetupFailures`].
#[derive(Default)]
struct SetupCounters {
    dial: AtomicU64,
    handshake: AtomicU64,
    overlay_mismatch: AtomicU64,
}

impl SetupCounters {
    fn snapshot(&self) -> SetupFailures {
        SetupFailures {
            dial: self.dial.load(Ordering::Relaxed),
            handshake: self.handshake.load(Ordering::Relaxed),
            overlay_mismatch: self.overlay_mismatch.load(Ordering::Relaxed),
        }
    }
}

/// A live, settled, zero-debt connection parked between fetches
/// (daemon-warm mode). Reusing one skips dial + handshake +
/// settle-wait + initial-prepay — the measured ~8–10 s per-connection
/// dead time — and keeps what only a connection that never closed
/// still has at the peer: our surplus and the grown threshold.
pub struct ParkedConn {
    control: Control,
    peer_id: PeerId,
    overlay: [u8; 32],
    beneficiary: [u8; 20],
    alive: Arc<AtomicBool>,
    bye: tokio::sync::oneshot::Sender<()>,
    threshold_rx: watch::Receiver<Option<U256>>,
    lambda_ms: u64,
    /// Units prepaid and not yet consumed over this connection. Bee
    /// holds them as our surplus until the connection closes.
    surplus_units: u64,
}

/// Pool of parked connections keyed by overlay, shared across fetches.
pub type ConnPool = Mutex<HashMap<[u8; 32], ParkedConn>>;

/// Prepaid, unconsumed units on the connections parked in `pool`. They
/// are forfeited when those connections close, and dropping the pool
/// closes them.
#[must_use]
pub fn parked_surplus_units(pool: &ConnPool) -> u64 {
    pool.lock()
        .map_or(0, |g| g.values().map(|c| c.surplus_units).sum())
}

use derived::{Behaviour, BehaviourEvent};

/// Holds only [`Behaviour`]: see `direct::derived` for why.
#[allow(unreachable_code)]
mod derived {
    use super::{identify, ping, StreamBehaviour};

    #[derive(libp2p::swarm::NetworkBehaviour)]
    pub(super) struct Behaviour {
        pub(super) stream: StreamBehaviour,
        pub(super) identify: identify::Behaviour,
        pub(super) ping: ping::Behaviour,
    }
}

/// First `depth` bits of an address as a bucket key (PO ≥ depth ⟺
/// equal first `depth` bits, so a storer's bucket is exactly the
/// chunks it is duty-bound to hold).
fn bucket_prefix(addr: &[u8; 32], depth: u8) -> u64 {
    let mut first = [0u8; 8];
    first.copy_from_slice(&addr[..8]);
    let v = u64::from_be_bytes(first);
    if depth == 0 {
        0
    } else {
        v >> (64 - u32::from(depth.min(63)))
    }
}

/// Shared per-neighborhood work buckets — the work-stealing pool.
struct WorkPool {
    buckets: Mutex<HashMap<u64, Vec<[u8; 32]>>>,
}

impl WorkPool {
    fn pop(&self, prefix: u64) -> Option<[u8; 32]> {
        self.buckets.lock().ok()?.get_mut(&prefix)?.pop()
    }

    fn remaining(&self, prefix: u64) -> usize {
        self.buckets
            .lock()
            .ok()
            .and_then(|b| b.get(&prefix).map(Vec::len))
            .unwrap_or(0)
    }

    fn drain_all(&self) -> Vec<[u8; 32]> {
        let Ok(mut b) = self.buckets.lock() else {
            return Vec::new();
        };
        b.drain().flat_map(|(_, v)| v).collect()
    }
}

/// Fetch `chunk_addrs` across `opts.connections` settled storer
/// connections (from `cache`) plus a bee fallback, landing chunks in
/// the on-disk store.
///
/// # Errors
/// Fails on unrecoverable setup (swarm build, chain read). Per-chunk
/// and per-peer failures are recorded, not fatal.
///
/// # Panics
/// Only on a poisoned internal mutex.
#[allow(clippy::too_many_lines)]
pub async fn fetch_scheduled(
    id: &Identity,
    cache: &TopologyCache,
    chunk_addrs: Vec<[u8; 32]>,
    opts: &ScheduleOptions,
    warm_pool: Option<Arc<ConnPool>>,
) -> Result<ScheduleReport> {
    let mut report = ScheduleReport {
        chunks_total: chunk_addrs.len(),
        ..Default::default()
    };
    let store = Arc::new(ChunkStore::open(&opts.store_base)?);
    let peerstate = Arc::new(PeerStateStore::open(&opts.peerstate_path));

    // Resume: drop chunks already stored.
    let needed: Vec<[u8; 32]> = chunk_addrs
        .into_iter()
        .filter(|a| !store.contains(a))
        .collect();
    if needed.is_empty() {
        report.wall = Duration::ZERO;
        return Ok(report);
    }

    // Cached invariant read (once) + shared global cheque spend cap +
    // ONE PERSISTED outbound ledger shared by every connection and
    // every run (bee's chequestore keeps the highest validated
    // cumulative forever — the M4 diagnosis).
    let issuable = read_chequebook_issuable_raw(&opts.rpc_url, opts.chequebook).await?;
    let issued_plur = Arc::new(AtomicU64::new(0));
    let ledger = crate::ledger::FastLedger::open(opts.ledger_path.clone(), &opts.chequebook)?;
    tracing::info!(%issuable, "chequebook cached invariant read once (shared spend cap across connections)");

    // Select storers per bucket: breadth first (one per non-empty
    // bucket, largest buckets first), then redundancy rounds.
    let selected = select_storers(
        cache,
        &needed,
        opts.depth,
        opts.redundancy.max(1),
        &peerstate,
    );
    if selected.is_empty() && opts.direct_only {
        return Err(anyhow!("no storer in the cache covers any needed chunk"));
    }
    let selected_was_empty = selected.is_empty();
    let covered: std::collections::HashSet<u64> = selected.keys().copied().collect();

    // Route chunks: covered → shared work buckets (any covering
    // connection pulls); uncovered → fallback now (or dropped).
    let (fb_tx, fb_rx) = mpsc::unbounded_channel::<[u8; 32]>();
    let mut buckets: HashMap<u64, Vec<[u8; 32]>> = HashMap::new();
    for addr in &needed {
        let p = bucket_prefix(addr, opts.depth);
        if covered.contains(&p) {
            buckets.entry(p).or_default().push(*addr);
        } else if opts.direct_only {
            report.chunks_dropped_uncovered += 1;
        } else {
            let _ = fb_tx.send(*addr);
        }
    }
    let pool = Arc::new(WorkPool {
        buckets: Mutex::new(buckets),
    });

    // Shared result counters.
    let direct_bytes = Arc::new(AtomicU64::new(0));
    let direct_ok = Arc::new(AtomicU64::new(0));
    let cheques = Arc::new(AtomicU64::new(0));
    let cheque_plur = Arc::new(AtomicU64::new(0));
    let refresh_units = Arc::new(AtomicU64::new(0));
    let opened = Arc::new(AtomicU64::new(0));
    let zero_confirmed = Arc::new(AtomicU64::new(0));
    let lambdas_measured = Arc::new(AtomicU64::new(0));
    let surplus_forfeited = Arc::new(AtomicU64::new(0));
    let surplus_kept = Arc::new(AtomicU64::new(0));
    let setup = Arc::new(SetupCounters::default());

    // Fallback worker (bee forwarding) drains uncovered + failed chunks.
    let fallback = BeeApiFetcher::new(&opts.bee_url)?;
    let fb_store = store.clone();
    let fb_bytes = Arc::new(AtomicU64::new(0));
    let fb_bytes2 = fb_bytes.clone();
    let fb_count = Arc::new(AtomicU64::new(0));
    let fb_count2 = fb_count.clone();
    let fb_handle = tokio::spawn(async move {
        use ant_retrieval::ChunkFetcher;
        let mut rx = fb_rx;
        let fallback = Arc::new(fallback);
        let mut fails: Vec<String> = Vec::new();
        // Modest concurrency: bee serializes cold forwarding retrievals
        // per request, so a few in flight cut the tail-drain wall time
        // without leaning on the local node.
        let mut tasks: tokio::task::JoinSet<Option<String>> = tokio::task::JoinSet::new();
        loop {
            while tasks.len() >= 8 {
                if let Some(Ok(Some(err))) = tasks.join_next().await {
                    fails.push(err);
                }
            }
            let Some(addr) = rx.recv().await else { break };
            if fb_store.contains(&addr) {
                continue;
            }
            let f = fallback.clone();
            let st = fb_store.clone();
            let b = fb_bytes2.clone();
            let c = fb_count2.clone();
            tasks.spawn(async move {
                match f.fetch(addr).await {
                    Ok(wire) => {
                        let _ = st.put(addr, &wire);
                        b.fetch_add(wire.len() as u64, Ordering::Relaxed);
                        c.fetch_add(1, Ordering::Relaxed);
                        None
                    }
                    Err(err) => Some(format!("fallback {}: {err}", hex::encode(addr))),
                }
            });
        }
        while let Some(joined) = tasks.join_next().await {
            if let Ok(Some(err)) = joined {
                fails.push(err);
            }
        }
        fails
    });

    // ROLLING ADMISSION: a fixed window of concurrent connections fed
    // from the target queue — when a connection finishes its bucket,
    // the next uncovered bucket's storer is dialed immediately. No
    // wave barriers: fast connections never idle behind slow ones
    // (the pass structure cost runs 8/9 ~200 s of setup + idle).
    let wind_down = Arc::new(AtomicBool::new(false));
    let started = Instant::now();
    let window = opts.connections.max(1);
    let mut dispatch = Dispatch::new(selected);
    let mut inflight: tokio::task::JoinSet<(u64, u64, u64)> = tokio::task::JoinSet::new();
    let make_args = |storer: Selected| ConnArgs {
        id_secret: id.secret,
        id_nonce: id.nonce,
        keypair: id.keypair.clone(),
        storer,
        pool: pool.clone(),
        network_id: opts.network_id,
        chain_id: opts.chain_id,
        chequebook: opts.chequebook,
        issuable,
        issued_plur: issued_plur.clone(),
        ledger: ledger.clone(),
        max_issue_plur: opts.max_issue_plur,
        pipeline: opts.start_depth.clamp(1, 32),
        store: store.clone(),
        fallback: fb_tx.clone(),
        peerstate: peerstate.clone(),
        measure_lambda: opts.measure_lambda,
        prepay: opts.prepay,
        warm: None,
        park_into: warm_pool.clone(),
        surplus_forfeited: surplus_forfeited.clone(),
        surplus_kept: surplus_kept.clone(),
        setup: setup.clone(),
        wind_down: wind_down.clone(),
        direct_bytes: direct_bytes.clone(),
        direct_ok: direct_ok.clone(),
        cheques: cheques.clone(),
        cheque_plur: cheque_plur.clone(),
        refresh_units: refresh_units.clone(),
        opened: opened.clone(),
        zero_confirmed: zero_confirmed.clone(),
        lambdas_measured: lambdas_measured.clone(),
    };

    // Progress sampler: one INFO line per 10 s so the log yields a
    // completion curve (time-to-90% is the straggler-honest metric),
    // plus the stall detector driving the graceful wind-down.
    let sampler_stop = Arc::new(AtomicBool::new(false));
    {
        let stop = sampler_stop.clone();
        let ok = direct_ok.clone();
        let bytes = direct_bytes.clone();
        let t0 = started;
        let wind = wind_down.clone();
        let stall_exit = opts.stall_exit;
        tokio::spawn(async move {
            let mut prev = [0u64; 2];
            while !stop.load(Ordering::Relaxed) {
                tokio::time::sleep(Duration::from_secs(10)).await;
                let now = ok.load(Ordering::Relaxed);
                tracing::info!(
                    target: "m5progress",
                    t_s = t0.elapsed().as_secs(),
                    chunks = now,
                    bytes = bytes.load(Ordering::Relaxed),
                    "progress"
                );
                if stall_exit
                    && t0.elapsed() >= Duration::from_secs(90)
                    && now.saturating_sub(prev[0]) < 20
                    && !wind.swap(true, Ordering::Relaxed)
                {
                    tracing::info!("direct plane trickling (<40 chunks/20s) — winding down");
                }
                prev[0] = prev[1];
                prev[1] = now;
            }
        });
    }

    let mut residual = 0u64;
    loop {
        // Refill: every free slot goes to the currently most critical
        // bucket's best unused member (continuous replanning).
        while inflight.len() < window && !wind_down.load(Ordering::Relaxed) {
            let Some((t, rate)) = dispatch.next(&pool) else {
                break;
            };
            let prefix = t.prefix;
            let warm = match warm_pool
                .as_ref()
                .and_then(|p| p.lock().ok()?.remove(&t.overlay))
            {
                Some(c) if c.alive.load(Ordering::Relaxed) => Some(c),
                Some(dead) => {
                    // It closed while parked: its surplus went with it.
                    surplus_forfeited.fetch_add(dead.surplus_units, Ordering::Relaxed);
                    None
                }
                None => None,
            };
            let mut args = make_args(t);
            args.warm = warm;
            inflight.spawn(async move { (prefix, rate, run_connection(args).await) });
        }
        let Some(joined) = inflight.join_next().await else {
            break;
        };
        if let Ok((prefix, rate, r)) = joined {
            residual += r;
            dispatch.done(prefix, rate);
        }
    }
    sampler_stop.store(true, Ordering::Relaxed);
    // Chunks stranded in buckets whose every covering connection died.
    let stranded = pool.drain_all();
    for addr in stranded {
        if opts.direct_only {
            report.chunks_dropped_uncovered += 1;
        } else {
            let _ = fb_tx.send(addr);
        }
    }
    drop(fb_tx);
    let fb_fails = fb_handle.await.unwrap_or_default();
    store.flush()?;
    if let Err(err) = ledger.flush() {
        tracing::warn!("ledger flush: {err}");
    }

    report.wall = started.elapsed();
    report.connections_opened =
        usize::try_from(opened.load(Ordering::Relaxed)).unwrap_or(usize::MAX);
    report.direct_bytes = direct_bytes.load(Ordering::Relaxed);
    report.fallback_bytes = fb_bytes.load(Ordering::Relaxed);
    report.chunks_from_direct = direct_ok.load(Ordering::Relaxed);
    report.chunks_from_fallback = fb_count.load(Ordering::Relaxed);
    report.cheques_issued = cheques.load(Ordering::Relaxed);
    report.cheque_plur = u128::from(cheque_plur.load(Ordering::Relaxed));
    report.refresh_units = refresh_units.load(Ordering::Relaxed);
    report.residual_debt_units = residual;
    report.zero_confirmed_conns = zero_confirmed.load(Ordering::Relaxed);
    report.surplus_forfeited_units = surplus_forfeited.load(Ordering::Relaxed);
    report.surplus_kept_units = surplus_kept.load(Ordering::Relaxed);
    report.setup_failures = setup.snapshot();
    report.lambdas_measured = lambdas_measured.load(Ordering::Relaxed);
    report.chunks_failed = (needed.len() as u64)
        .saturating_sub(report.chunks_from_direct + report.chunks_from_fallback)
        .saturating_sub(report.chunks_dropped_uncovered);
    report.errors.extend(fb_fails);
    if report.connections_opened == 0 && !selected_was_empty {
        return Err(anyhow!("no storer connection established"));
    }
    Ok(report)
}

/// A selected storer: where to dial, who it is, which bucket it serves.
#[derive(Clone)]
struct Selected {
    underlay: Multiaddr,
    overlay: [u8; 32],
    prefix: u64,
}

/// Candidate tuple: (inverted effective bandwidth, λ class, inverted
/// threshold, RTT, underlay, overlay) — ordered so a plain tuple sort
/// ranks best first. Effective bandwidth is the measured service-rate
/// EWMA; an unmeasured peer is assumed MEDIAN (14 chunks/s) so
/// exploration interleaves with exploitation instead of starving.
type Candidate = (u64, u8, u64, u32, Multiaddr, [u8; 32]);

/// Assumed rate (tenths of chunks/s) for never-measured peers.
const ASSUMED_CPS_X10: u64 = 140;

/// Produce PER-BUCKET member lists, best measured bandwidth first, for
/// the critical-path dispatcher (which decides when a bucket earns a
/// second member — see [`Dispatch`]).
fn select_storers(
    cache: &TopologyCache,
    needed: &[[u8; 32]],
    depth: u8,
    redundancy: usize,
    peerstate: &PeerStateStore,
) -> HashMap<u64, Vec<(Selected, u64)>> {
    let mut bucket_count: HashMap<u64, usize> = HashMap::new();
    for a in needed {
        *bucket_count.entry(bucket_prefix(a, depth)).or_default() += 1;
    }
    // Candidates per bucket, quality-sorted.
    let mut per_bucket: HashMap<u64, Vec<Candidate>> = HashMap::new();
    for rec in cache.records() {
        let p = bucket_prefix(&rec.overlay, depth);
        if !bucket_count.contains_key(&p) {
            continue;
        }
        let Some(underlay) = rec.underlays.iter().find_map(|u| public_dialable(u)) else {
            continue;
        };
        let ps = peerstate.get(&rec.overlay).unwrap_or_default();
        // λ class: 0 = measured fast, 1 = unknown, 2 = measured slow.
        let class = match ps.lambda_ms {
            Some(l) if l <= 2_500 => 0u8,
            None => 1,
            Some(_) => 2,
        };
        let eff_rate = if ps.service_cps_x10 > 0 {
            u64::from(ps.service_cps_x10)
        } else {
            ASSUMED_CPS_X10
        };
        per_bucket.entry(p).or_default().push((
            u64::MAX - eff_rate, // ascending sort ⇒ higher bandwidth first
            class,
            u64::MAX - ps.threshold_last,
            rec.rtt_ms.unwrap_or(u32::MAX),
            underlay,
            rec.overlay,
        ));
    }
    for v in per_bucket.values_mut() {
        v.sort_by_key(|c| (c.0, c.1, c.2, c.3));
    }
    let _ = redundancy; // dispatcher caps parallelism dynamically
    per_bucket
        .into_iter()
        .map(|(p, cands)| {
            let members = cands
                .into_iter()
                .map(|c| {
                    (
                        Selected {
                            underlay: c.4,
                            overlay: c.5,
                            prefix: p,
                        },
                        u64::MAX - c.0, // effective rate ×10
                    )
                })
                .collect();
            (p, members)
        })
        .collect()
}

/// Critical-path dispatcher (the user's replanning design, 2026-08-24):
/// whenever a slot frees, dial the unused member of whichever bucket
/// most threatens the finish time — criticality = remaining chunks ÷
/// current active service rate (a bucket with work and NO active
/// member is infinitely critical; bigger buckets break ties). This
/// subsumes LPT (at start every bucket has rate 0, largest first),
/// avoids run-14's mid-run dilution (a second member joins only when
/// its bucket IS the critical path), and gives the endgame
/// all-members-parallel behaviour for the stragglers for free.
struct Dispatch {
    /// Unused candidates per bucket, best bandwidth first.
    cands: HashMap<u64, Vec<(Selected, u64)>>,
    /// Already-dialed candidates, kept for bounded recycling: a bucket
    /// with work left, nothing active and nothing unused re-tries its
    /// members instead of stranding remnants to mop-up passes (run 16:
    /// 14,488 chunks stranded this way).
    used: HashMap<u64, Vec<(Selected, u64)>>,
    recycles: HashMap<u64, u32>,
    /// Sum of active members' effective rates (×10) per bucket.
    active_rate: HashMap<u64, u64>,
    active_n: HashMap<u64, usize>,
}

impl Dispatch {
    fn new(cands: HashMap<u64, Vec<(Selected, u64)>>) -> Self {
        Self {
            cands,
            used: HashMap::new(),
            recycles: HashMap::new(),
            active_rate: HashMap::new(),
            active_n: HashMap::new(),
        }
    }

    fn next(&mut self, pool: &WorkPool) -> Option<(Selected, u64)> {
        // Recycle exhausted buckets that still hold work (≤3 rounds).
        let refill: Vec<u64> = self
            .used
            .iter()
            .filter(|(p, v)| {
                !v.is_empty()
                    && self.cands.get(*p).is_none_or(Vec::is_empty)
                    && self.active_n.get(*p).copied().unwrap_or(0) == 0
                    && pool.remaining(**p) >= 30
                    && self.recycles.get(*p).copied().unwrap_or(0) < 3
            })
            .map(|(p, _)| *p)
            .collect();
        for p in refill {
            let v = self.used.remove(&p).unwrap_or_default();
            self.cands.insert(p, v);
            *self.recycles.entry(p).or_default() += 1;
        }
        let mut best: Option<(u128, u64)> = None;
        for (&p, v) in &self.cands {
            if v.is_empty() {
                continue;
            }
            let rem = pool.remaining(p) as u128;
            if rem == 0 {
                continue;
            }
            let active = self.active_n.get(&p).copied().unwrap_or(0);
            // A near-empty bucket already being served needs no help.
            if rem < 30 && active > 0 {
                continue;
            }
            let rate = u128::from(self.active_rate.get(&p).copied().unwrap_or(0));
            let crit = rem
                .saturating_mul(10_000)
                .checked_div(rate)
                .unwrap_or(u128::MAX / 2 + rem);
            if best.is_none_or(|(c, _)| crit > c) {
                best = Some((crit, p));
            }
        }
        let (_, p) = best?;
        let (sel, rate) = self.cands.get_mut(&p)?.remove(0);
        self.used.entry(p).or_default().push((sel.clone(), rate));
        *self.active_rate.entry(p).or_default() += rate.max(1);
        *self.active_n.entry(p).or_default() += 1;
        Some((sel, rate))
    }

    fn done(&mut self, prefix: u64, rate: u64) {
        if let Some(r) = self.active_rate.get_mut(&prefix) {
            *r = r.saturating_sub(rate.max(1));
        }
        if let Some(n) = self.active_n.get_mut(&prefix) {
            *n = n.saturating_sub(1);
        }
    }
}

fn public_dialable(u: &str) -> Option<Multiaddr> {
    if u.starts_with("/ip4/")
        && !u.starts_with("/ip4/10.")
        && !u.starts_with("/ip4/192.168")
        && !u.starts_with("/ip4/172.")
        && !u.contains("/ws")
    {
        u.parse().ok()
    } else {
        None
    }
}

fn build_swarm(keypair: &libp2p::identity::Keypair) -> Result<libp2p::Swarm<Behaviour>> {
    let behaviour = Behaviour {
        stream: StreamBehaviour::default(),
        identify: identify::Behaviour::new(
            identify::Config::new("bee/2.8.0".into(), keypair.public())
                .with_agent_version("directswarm/0.1.0".into()),
        ),
        ping: ping::Behaviour::new(ping::Config::new()),
    };
    Ok(SwarmBuilder::with_existing_identity(keypair.clone())
        .with_tokio()
        .with_tcp(
            tcp::Config::default(),
            noise::Config::new,
            yamux::Config::default,
        )?
        .with_dns_config(
            dns::ResolverConfig::cloudflare(),
            dns::ResolverOpts::default(),
        )
        .with_behaviour(|_| behaviour)
        .expect("infallible behaviour")
        .with_swarm_config(|c| c.with_idle_connection_timeout(Duration::from_secs(600)))
        .build())
}

struct ConnArgs {
    id_secret: [u8; 32],
    id_nonce: [u8; 32],
    keypair: libp2p::identity::Keypair,
    storer: Selected,
    pool: Arc<WorkPool>,
    network_id: u64,
    chain_id: u64,
    chequebook: [u8; 20],
    issuable: U256,
    issued_plur: Arc<AtomicU64>,
    ledger: Arc<crate::ledger::FastLedger>,
    max_issue_plur: u64,
    pipeline: usize,
    store: Arc<ChunkStore>,
    fallback: mpsc::UnboundedSender<[u8; 32]>,
    peerstate: Arc<PeerStateStore>,
    measure_lambda: bool,
    prepay: bool,
    /// Reused live connection (skips all setup) — daemon-warm mode.
    warm: Option<ParkedConn>,
    /// Park the connection here at clean close instead of hanging up.
    park_into: Option<Arc<ConnPool>>,
    surplus_forfeited: Arc<AtomicU64>,
    surplus_kept: Arc<AtomicU64>,
    setup: Arc<SetupCounters>,
    /// Set by the stall detector: stop admitting, sweep, exit.
    wind_down: Arc<AtomicBool>,
    direct_bytes: Arc<AtomicU64>,
    direct_ok: Arc<AtomicU64>,
    cheques: Arc<AtomicU64>,
    cheque_plur: Arc<AtomicU64>,
    refresh_units: Arc<AtomicU64>,
    opened: Arc<AtomicU64>,
    zero_confirmed: Arc<AtomicU64>,
    lambdas_measured: Arc<AtomicU64>,
}

/// Everything the settlement/pacing side of one connection shares.
struct Pacer {
    mirror: Arc<Mirror>,
    threshold_rx: watch::Receiver<Option<U256>>,
    /// Validation-latency estimate for the exposure window.
    lambda_ms: u64,
    /// (emit time, units) of cheques possibly still validating.
    unvalidated: VecDeque<(Instant, u64)>,
    /// Announced exchange rate once known (spend projection).
    rate: u64,
    /// Units settled on this connection (cheques + refreshes).
    settled_units: u64,
    /// Units prepaid (bee-side surplus). Mirror debt counts consumption;
    /// bee's view of our debt is mirror debt MINUS this.
    prepaid: u64,
    /// Rolling estimate of this bucket's per-chunk price.
    avg_price: u64,
    last_refresh: Option<Instant>,
    last_cheque: Option<Instant>,
}

/// What a connection that never closed carries from its last fetch
/// into the next one.
#[derive(Clone, Copy)]
struct Warm {
    lambda_ms: u64,
    surplus_units: u64,
}

impl Pacer {
    /// Pacing state for one fetch over a connection.
    ///
    /// Bee zeroes a peer's balance and surplus at every connect, so a
    /// new connection (`warm` = `None`) holds no credit, whatever an
    /// earlier connection to the same peer left unconsumed. Only a
    /// connection that never closed still holds its own.
    fn start(
        threshold_rx: watch::Receiver<Option<U256>>,
        known_lambda_ms: Option<u64>,
        warm: Option<Warm>,
    ) -> Self {
        Self {
            mirror: Arc::new(Mirror::default()),
            threshold_rx,
            lambda_ms: warm
                .map(|w| w.lambda_ms)
                .or(known_lambda_ms)
                .unwrap_or(DEFAULT_LAMBDA_MS),
            unvalidated: VecDeque::new(),
            rate: DEFAULT_RATE,
            settled_units: 0,
            prepaid: warm.map_or(0, |w| w.surplus_units),
            avg_price: DEFAULT_CHUNK_PRICE,
            last_refresh: None,
            last_cheque: None,
        }
    }

    fn threshold(&self) -> u64 {
        self.threshold_rx
            .borrow()
            .as_ref()
            .map_or(DEFAULT_THRESHOLD, |t| {
                u64::try_from(*t).unwrap_or(DEFAULT_THRESHOLD)
            })
    }

    fn window(&self) -> Duration {
        Duration::from_millis(self.lambda_ms.clamp(LAMBDA_MIN_MS, LAMBDA_MAX_MS) * 3 / 2)
    }

    fn unvalidated_sum(&mut self) -> u64 {
        let w = self.window();
        while let Some(&(at, _)) = self.unvalidated.front() {
            if at.elapsed() > w {
                self.unvalidated.pop_front();
            } else {
                break;
            }
        }
        self.unvalidated.iter().map(|&(_, u)| u).sum()
    }

    /// Exposure gate for one more reservation of `price` units:
    /// mirror debt + reserved + unvalidated + price ≤ prepaid + 1.05 × T.
    /// A just-emitted prepay sits in the unvalidated window, cancelling
    /// its own credit until the peer has had time to validate it.
    fn admit(&mut self, price: u64) -> bool {
        let t = self.threshold();
        let unval = self.unvalidated_sum();
        let limit = (self.prepaid + t.saturating_mul(105) / 100).saturating_sub(unval);
        self.mirror.try_reserve(price, limit)
    }
}

/// Units to prepay before a connection starts on its bucket: the work
/// in sight, at most one slice, less what the connection already holds.
/// Sized to the work because a prepayment left unconsumed is forfeited
/// when the connection closes. A connection that already holds credit
/// tops up only for a real shortfall.
fn opening_prepay_units(bucket_remaining: usize, held: u64, price: u64) -> u64 {
    let chunks = u64::try_from(bucket_remaining)
        .unwrap_or(u64::MAX)
        .min(PREPAY_SLICE_CHUNKS);
    let target = chunks.saturating_mul(price);
    if held == 0 {
        target
    } else if target > held.saturating_add(price.saturating_mul(PREPAY_TOPUP_MIN_CHUNKS)) {
        target - held
    } else {
        0
    }
}

/// One connection actor. Returns residual unsettled units (0 clean).
#[allow(clippy::too_many_lines)]
async fn run_connection(mut a: ConnArgs) -> u64 {
    // Daemon-warm path: a parked live connection needs no setup at all.
    if let Some(w) = a.warm.take() {
        a.opened.fetch_add(1, Ordering::Relaxed);
        return run_established(
            a,
            Established {
                control: w.control,
                peer_id: w.peer_id,
                remote_overlay: w.overlay,
                beneficiary: w.beneficiary,
                alive: w.alive,
                bye_tx: w.bye,
                threshold_rx: w.threshold_rx,
                warm: Some(Warm {
                    lambda_ms: w.lambda_ms,
                    surplus_units: w.surplus_units,
                }),
            },
        )
        .await;
    }
    let Some(peer_id) = crate::direct::extract_peer_id(&a.storer.underlay) else {
        a.setup.dial.fetch_add(1, Ordering::Relaxed);
        return 0;
    };
    let mut swarm = match build_swarm(&a.keypair) {
        Ok(s) => s,
        Err(err) => {
            tracing::debug!(%peer_id, "swarm build failed: {err}");
            a.setup.dial.fetch_add(1, Ordering::Relaxed);
            return 0;
        }
    };
    let mut control = swarm.behaviour().stream.new_control();
    let (threshold_tx, threshold_rx) = watch::channel::<Option<U256>>(None);
    if mount_sinks(&mut control, threshold_tx).is_err() {
        a.setup.dial.fetch_add(1, Ordering::Relaxed);
        return 0;
    }

    let dial_started = Instant::now();
    if swarm.dial(a.storer.underlay.clone()).is_err() {
        a.setup.dial.fetch_add(1, Ordering::Relaxed);
        return 0;
    }
    let alive = Arc::new(AtomicBool::new(true));
    let (est_tx, est_rx) = tokio::sync::oneshot::channel::<()>();
    let (bye_tx, mut bye_rx) = tokio::sync::oneshot::channel::<()>();
    {
        let alive = alive.clone();
        tokio::spawn(async move {
            let mut est_tx = Some(est_tx);
            loop {
                tokio::select! {
                    evt = futures::StreamExt::next(&mut swarm) => match evt {
                        None => break,
                        Some(SwarmEvent::ConnectionEstablished { peer_id: p, .. }) if p == peer_id => {
                            if let Some(tx) = est_tx.take() { let _ = tx.send(()); }
                        }
                        Some(SwarmEvent::ConnectionClosed { peer_id: p, .. }) if p == peer_id => {
                            alive.store(false, Ordering::Relaxed);
                        }
                        // Spares bee's 10 s peerstore wait in its handshake
                        // handler (see `direct::adopt_observed_addr`). The
                        // handshake doesn't wait for this: bee is released
                        // whenever the push lands.
                        Some(SwarmEvent::Behaviour(BehaviourEvent::Identify(
                            identify::Event::Received { peer_id: p, info, .. },
                        ))) if p == peer_id => {
                            if adopt_observed_addr(&mut swarm, &info.observed_addr) {
                                swarm.behaviour_mut().identify.push([peer_id]);
                            }
                        }
                        Some(_) => {}
                    },
                    _ = &mut bye_rx => {
                        let _ = swarm.disconnect_peer_id(peer_id);
                        tokio::time::sleep(Duration::from_millis(300)).await;
                        alive.store(false, Ordering::Relaxed);
                        break;
                    }
                }
            }
        });
    }

    // No connection within the timeout (a refused dial also ends here:
    // the swarm task reports only success), or that task is gone.
    if !matches!(tokio::time::timeout(DIAL_TIMEOUT, est_rx).await, Ok(Ok(()))) {
        let _ = bye_tx.send(());
        a.setup.dial.fetch_add(1, Ordering::Relaxed);
        return 0;
    }
    let dial_ms = dial_started.elapsed().as_millis();
    let hs_started = Instant::now();
    let id_for_hs = crate::identity::Identity {
        secret: a.id_secret,
        eth: [0u8; 20],
        nonce: a.id_nonce,
        overlay: [0u8; 32],
        keypair: a.keypair.clone(),
    };
    let handshake = tokio::time::timeout(
        DIAL_TIMEOUT,
        handshake_with_fallback_raw(
            &mut control,
            &id_for_hs,
            peer_id,
            &a.storer.underlay,
            a.network_id,
        ),
    )
    .await;
    let Ok(Ok(info)) = handshake else {
        let _ = bye_tx.send(());
        a.setup.handshake.fetch_add(1, Ordering::Relaxed);
        return 0;
    };
    tracing::debug!(
        %peer_id,
        dial_ms,
        handshake_ms = hs_started.elapsed().as_millis(),
        "connection setup"
    );
    if info.remote_overlay != a.storer.overlay {
        // Different node at this underlay than the cache promised —
        // its bucket assignment would be wrong; bail politely.
        tracing::debug!(%peer_id, "overlay mismatch vs topology cache");
        let _ = bye_tx.send(());
        a.setup.overlay_mismatch.fetch_add(1, Ordering::Relaxed);
        return 0;
    }
    a.opened.fetch_add(1, Ordering::Relaxed);
    // Wait for the pricing announcement instead of a fixed sleep (bee
    // announces within ~100-300 ms; cap at the old 2 s).
    {
        let mut rx = threshold_rx.clone();
        let _ = tokio::time::timeout(POST_HANDSHAKE_SETTLE, async {
            while rx.borrow().is_none() {
                if rx.changed().await.is_err() {
                    break;
                }
            }
        })
        .await;
    }

    run_established(
        a,
        Established {
            control,
            peer_id,
            remote_overlay: info.remote_overlay,
            beneficiary: info.remote_eth_address,
            alive,
            bye_tx,
            threshold_rx,
            warm: None,
        },
    )
    .await
}

/// Everything a live, handshaken, threshold-announced connection needs.
struct Established {
    control: Control,
    peer_id: PeerId,
    remote_overlay: [u8; 32],
    beneficiary: [u8; 20],
    alive: Arc<AtomicBool>,
    bye_tx: tokio::sync::oneshot::Sender<()>,
    threshold_rx: watch::Receiver<Option<U256>>,
    /// `None` on a connection that was just dialed.
    warm: Option<Warm>,
}

/// Fetch + settle over an established connection, then park or close.
#[allow(clippy::too_many_lines)]
async fn run_established(a: ConnArgs, e: Established) -> u64 {
    let Established {
        control,
        peer_id,
        remote_overlay,
        beneficiary,
        alive,
        bye_tx,
        threshold_rx,
        warm,
    } = e;
    let known = a.peerstate.get(&remote_overlay);
    // The pacer keeps the connection's own threshold feed; a reused
    // connection also reuses its measured λ and its unconsumed prepay.
    let mut pacer = Pacer::start(threshold_rx, known.and_then(|k| k.lambda_ms), warm);
    let mut ctx = ConnCtx {
        control,
        peer_id,
        overlay: remote_overlay,
        beneficiary,
        a: &a,
        alive: alive.clone(),
    };

    // First contact with an unknown peer: measure λ once, persist it.
    let mut measured_lambda: Option<u64> = None;
    if known.and_then(|k| k.lambda_ms).is_none() && a.measure_lambda && !a.prepay {
        if let Some(l) = measure_lambda(&mut ctx, &mut pacer).await {
            pacer.lambda_ms = l;
            measured_lambda = Some(l);
            a.lambdas_measured.fetch_add(1, Ordering::Relaxed);
            tracing::info!(peer=%peer_id, lambda_ms=l, "validation latency measured");
        }
    }

    // Prepay mode: emit the initial slice NOW so its validation window
    // overlaps the remaining connection setup instead of freezing the
    // first seconds of flow (measured: ~10 s dead start per connection
    // when the prepay waited for the drive loop's first settle tick).
    if ctx.a.prepay {
        let units = opening_prepay_units(
            ctx.a.pool.remaining(ctx.a.storer.prefix),
            pacer.prepaid,
            pacer.avg_price,
        );
        if units > 0 {
            if let Err(err) = emit_prepay(&mut ctx, &mut pacer, units).await {
                tracing::debug!(peer=%peer_id, "initial prepay failed (drive loop will retry): {err}");
            }
        }
    }

    // Main fetch + settle loop.
    let conn_ok_before = a.direct_ok.load(Ordering::Relaxed);
    let flow_started = Instant::now();
    let residual = drive(&mut ctx, &mut pacer).await;
    let flow_secs = flow_started.elapsed().as_secs_f64();
    // direct_ok is global; per-conn counting via the local task counter
    // would race with siblings, so sample from the mirror instead:
    // consumed units / avg price ≈ chunks served by THIS connection.
    let (consumed_units, _) = pacer.mirror.snapshot();
    let _ = conn_ok_before;
    #[allow(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        clippy::cast_precision_loss
    )]
    let rate_cps_x10 = if flow_secs >= 5.0 && consumed_units >= pacer.avg_price * 50 {
        Some(
            ((consumed_units as f64 / f64::from(u32::try_from(pacer.avg_price).unwrap_or(230_000)))
                / flow_secs
                * 10.0) as u32,
        )
    } else {
        None
    };

    // Bee-side zero confirmation (only meaningful on a live conn).
    let mut confirmed = false;
    if residual == 0 && alive.load(Ordering::Relaxed) {
        let wait = pacer.lambda_ms.clamp(2_500, LAMBDA_MAX_MS) + 1_500;
        tokio::time::sleep(Duration::from_millis(wait)).await;
        if let Ok(0) = refresh_probe(&mut ctx.control, peer_id, LAMBDA_PROBE_UNITS).await {
            confirmed = true;
            a.zero_confirmed.fetch_add(1, Ordering::Relaxed);
        }
    }
    // Prepaid and not consumed. It stays ours only while this
    // connection stays open, and we count on it in the next fetch only
    // if the peer has just confirmed that it sees no debt: a prepay it
    // refused would otherwise come back as credit we do not have.
    let (debt_end, _) = pacer.mirror.snapshot();
    let leftover = pacer.prepaid.saturating_sub(debt_end);
    let carried = if confirmed { leftover } else { 0 };
    a.peerstate.record(
        &remote_overlay,
        &crate::peerstate::PeerObservation {
            threshold: pacer.threshold(),
            lambda_ms: measured_lambda,
            settled_units_delta: pacer.settled_units,
            service_cps_x10: rate_cps_x10,
            clean_close: residual == 0 && confirmed,
        },
    );
    // Daemon-warm: park a healthy, settled connection for the next
    // fetch instead of hanging up.
    if let Some(pool) = &a.park_into {
        if residual == 0 && alive.load(Ordering::Relaxed) {
            if let Ok(mut g) = pool.lock() {
                g.insert(
                    remote_overlay,
                    ParkedConn {
                        control: ctx.control.clone(),
                        peer_id,
                        overlay: remote_overlay,
                        beneficiary,
                        alive: alive.clone(),
                        bye: bye_tx,
                        threshold_rx: pacer.threshold_rx.clone(),
                        lambda_ms: pacer.lambda_ms,
                        surplus_units: carried,
                    },
                );
                a.surplus_kept.fetch_add(carried, Ordering::Relaxed);
                a.surplus_forfeited
                    .fetch_add(leftover - carried, Ordering::Relaxed);
                return 0;
            }
        }
    }
    // Hanging up (or already hung up on): bee zeroes our surplus at
    // the next connect, so the leftover is spent for nothing.
    a.surplus_forfeited.fetch_add(leftover, Ordering::Relaxed);
    let _ = bye_tx.send(());
    residual
}

struct ConnCtx<'a> {
    control: Control,
    peer_id: PeerId,
    overlay: [u8; 32],
    beneficiary: [u8; 20],
    a: &'a ConnArgs,
    alive: Arc<AtomicBool>,
}

/// Emit one PREPAY/top-up cheque for `units`: bee books it as surplus
/// (ours for as long as this connection stays open).
/// No mirror credit — consumption shows as mirror debt against
/// `pacer.prepaid`.
async fn emit_prepay(ctx: &mut ConnCtx<'_>, pacer: &mut Pacer, units: u64) -> Result<()> {
    let outcome = emit_settlement_cheque(ChequeEmit {
        control: &mut ctx.control,
        peer_id: ctx.peer_id,
        secret: &ctx.a.id_secret,
        chequebook: ctx.a.chequebook,
        beneficiary: ctx.beneficiary,
        chain_id: ctx.a.chain_id,
        debt_units: units,
        ledger: &ctx.a.ledger,
        issuable: ctx.a.issuable,
        issued_plur: &ctx.a.issued_plur,
        max_issue_plur: ctx.a.max_issue_plur,
    })
    .await?;
    pacer.prepaid += units;
    pacer.settled_units += units;
    pacer.unvalidated.push_back((Instant::now(), units));
    pacer.last_cheque = Some(Instant::now());
    pacer.rate = u64::try_from(outcome.rate).unwrap_or(DEFAULT_RATE);
    ctx.a.cheques.fetch_add(1, Ordering::Relaxed);
    ctx.a.cheque_plur.fetch_add(
        u64::try_from(outcome.plur).unwrap_or(u64::MAX),
        Ordering::Relaxed,
    );
    Ok(())
}

/// Emit one cheque for `units` under the global spend cap; instant
/// mirror credit (bee's `NotifyPaymentSent` semantics) + unvalidated
/// tracking.
async fn emit(ctx: &mut ConnCtx<'_>, pacer: &mut Pacer, units: u64) -> Result<()> {
    let outcome = emit_settlement_cheque(ChequeEmit {
        control: &mut ctx.control,
        peer_id: ctx.peer_id,
        secret: &ctx.a.id_secret,
        chequebook: ctx.a.chequebook,
        beneficiary: ctx.beneficiary,
        chain_id: ctx.a.chain_id,
        debt_units: units,
        ledger: &ctx.a.ledger,
        issuable: ctx.a.issuable,
        issued_plur: &ctx.a.issued_plur,
        max_issue_plur: ctx.a.max_issue_plur,
    })
    .await?;
    pacer.mirror.credit(units);
    pacer.settled_units += units;
    pacer.unvalidated.push_back((Instant::now(), units));
    pacer.last_cheque = Some(Instant::now());
    pacer.rate = u64::try_from(outcome.rate).unwrap_or(DEFAULT_RATE);
    ctx.a.cheques.fetch_add(1, Ordering::Relaxed);
    ctx.a.cheque_plur.fetch_add(
        u64::try_from(outcome.plur).unwrap_or(u64::MAX),
        Ordering::Relaxed,
    );
    Ok(())
}

async fn refresh(ctx: &mut ConnCtx<'_>, pacer: &mut Pacer) {
    let (debt, _) = pacer.mirror.snapshot();
    let debt = debt.saturating_sub(pacer.prepaid);
    if debt > 0 {
        if let Ok(ok) = ant_p2p::pseudosettle::refresh_peer(&mut ctx.control, ctx.peer_id).await {
            if ok.accepted > 0 {
                pacer.mirror.credit(ok.accepted);
                pacer.settled_units += ok.accepted;
                ctx.a
                    .refresh_units
                    .fetch_add(ok.accepted, Ordering::Relaxed);
            }
        }
    }
    pacer.last_refresh = Some(Instant::now());
}

/// Measure this peer's cheque-validation latency once: build a little
/// debt (real work — the chunks land in the store), sweep it with one
/// cheque, then small-probe until the peer's ACK hits zero twice.
async fn measure_lambda(ctx: &mut ConnCtx<'_>, pacer: &mut Pacer) -> Option<u64> {
    let t = pacer.threshold();
    let target = (t * 4 / 10).max(LAMBDA_PROBE_UNITS * 6);
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline && ctx.alive.load(Ordering::Relaxed) {
        let (debt, _) = pacer.mirror.snapshot();
        if debt >= target {
            break;
        }
        let Some(addr) = ctx.a.pool.pop(ctx.a.storer.prefix) else {
            break;
        };
        if ctx.a.store.contains(&addr) {
            continue;
        }
        let price = Accounting::peer_price(&ctx.overlay, &addr);
        if !pacer.mirror.try_reserve(price, t / 2) {
            break;
        }
        if let Ok(chunk) = retrieve_chunk(&mut ctx.control, ctx.peer_id, addr).await {
            pacer.mirror.apply(price);
            let _ = ctx.a.store.put(addr, &chunk.data);
            ctx.a
                .direct_bytes
                .fetch_add(chunk.data.len() as u64, Ordering::Relaxed);
            ctx.a.direct_ok.fetch_add(1, Ordering::Relaxed);
        } else {
            pacer.mirror.release(price);
            let _ = ctx.a.fallback.send(addr);
            break;
        }
    }
    let (debt, _) = pacer.mirror.snapshot();
    if debt < LAMBDA_PROBE_UNITS * 4 {
        return None;
    }
    // Let the peer's per-second refresh timestamp tick over.
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    emit(ctx, pacer, debt).await.ok()?;
    let t0 = Instant::now();
    let mut zero_at: Option<u64> = None;
    while t0.elapsed() < LAMBDA_PROBE_TIMEOUT {
        tokio::time::sleep(LAMBDA_PROBE_INTERVAL).await;
        let Ok(accepted) = refresh_probe(&mut ctx.control, ctx.peer_id, LAMBDA_PROBE_UNITS).await
        else {
            continue;
        };
        if accepted > 0 {
            pacer.settled_units += accepted;
            ctx.a.refresh_units.fetch_add(accepted, Ordering::Relaxed);
        }
        let ms = u64::try_from(t0.elapsed().as_millis()).unwrap_or(u64::MAX);
        match (accepted, zero_at) {
            (0, Some(first)) => {
                pacer.last_refresh = Some(Instant::now());
                return Some(first);
            }
            (0, None) => zero_at = Some(ms),
            _ => zero_at = None,
        }
    }
    pacer.last_refresh = Some(Instant::now());
    Some(LAMBDA_MAX_MS) // timeout ⇒ treat as slow, pace accordingly
}

/// The per-connection fetch + settle loop. Pulls work from the shared
/// bucket, admits fetches under the exposure gate, refreshes on
/// cadence, sweeps debt with full-size cheques, and finishes with a
/// zero-debt sweep. Returns residual unsettled units.
#[allow(clippy::too_many_lines)]
async fn drive(ctx: &mut ConnCtx<'_>, pacer: &mut Pacer) -> u64 {
    let mut tasks: tokio::task::JoinSet<()> = tokio::task::JoinSet::new();
    let mut pending: Option<[u8; 32]> = None;
    let mut spend_stop = false;
    let mut bucket_drained = false;
    let mut finishing = false;
    let mut sweep_attempts = 0u32;
    loop {
        if !ctx.alive.load(Ordering::Relaxed) {
            // Peer hung up: in-flight tasks fail over on their own;
            // whatever debt remains is unpayable now.
            while tasks.join_next().await.is_some() {}
            if let Some(addr) = pending.take() {
                let _ = ctx.a.fallback.send(addr);
            }
            let (debt, _) = pacer.mirror.snapshot();
            return debt.saturating_sub(pacer.prepaid);
        }

        // Global spend-cap projection: stop FETCHING with sweep room
        // left (a guard that blocks the final settlement strands debt).
        if !spend_stop {
            let (debt, reserved) = pacer.mirror.snapshot();
            let unpaid = (debt + reserved).saturating_sub(pacer.prepaid);
            let projected = u128::from(ctx.a.issued_plur.load(Ordering::SeqCst))
                + u128::from(unpaid) * u128::from(pacer.rate);
            if projected > u128::from(ctx.a.max_issue_plur) * 92 / 100 {
                spend_stop = true;
                tracing::info!(peer=%ctx.peer_id, "spend cap near: fetching stopped, sweeping");
            }
        }
        let halted = spend_stop || ctx.a.wind_down.load(Ordering::Relaxed);
        if halted {
            if let Some(addr) = pending.take() {
                let _ = ctx.a.fallback.send(addr);
            }
        }

        // Admit new fetches.
        while !finishing && !halted && tasks.len() < ctx.a.pipeline {
            let popped = pending
                .take()
                .or_else(|| ctx.a.pool.pop(ctx.a.storer.prefix));
            let Some(addr) = popped else {
                // Buckets only ever drain; emptiness is final.
                bucket_drained = true;
                break;
            };
            if ctx.a.store.contains(&addr) {
                continue;
            }
            let price = Accounting::peer_price(&ctx.overlay, &addr);
            pacer.avg_price = price.max(1);
            if !pacer.admit(price) {
                pending = Some(addr);
                break;
            }
            let mut c = ctx.control.clone();
            let peer_id = ctx.peer_id;
            let mirror = pacer.mirror.clone();
            let store = ctx.a.store.clone();
            let bytes = ctx.a.direct_bytes.clone();
            let ok_ctr = ctx.a.direct_ok.clone();
            let fb = ctx.a.fallback.clone();
            tasks.spawn(async move {
                if let Ok(chunk) = retrieve_chunk(&mut c, peer_id, addr).await {
                    mirror.apply(price);
                    let _ = store.put(addr, &chunk.data);
                    bytes.fetch_add(chunk.data.len() as u64, Ordering::Relaxed);
                    ok_ctr.fetch_add(1, Ordering::Relaxed);
                } else {
                    mirror.release(price);
                    let _ = fb.send(addr);
                }
            });
        }
        while tasks.try_join_next().is_some() {}

        // Settle: refresh cadence, then cheque policy.
        if pacer
            .last_refresh
            .is_none_or(|at| at.elapsed() >= REFRESH_MIN_INTERVAL)
        {
            refresh(ctx, pacer).await;
        }
        let (debt, _) = pacer.mirror.snapshot();
        let t = pacer.threshold();
        let cheque_due = pacer
            .last_cheque
            .is_none_or(|at| at.elapsed() >= CHEQUE_MIN_INTERVAL);
        if ctx.a.prepay && !finishing && !halted {
            // Prepay/top-up toward: consumed + min(remaining work, one
            // slice). Converges to the exact consumed amount as the
            // bucket drains, so residue at close is ≈ 0.
            let slice = pacer.avg_price.saturating_mul(PREPAY_SLICE_CHUNKS);
            let remaining = (ctx.a.pool.remaining(ctx.a.storer.prefix)
                + tasks.len()
                + usize::from(pending.is_some())) as u64
                * pacer.avg_price;
            let desired = debt + remaining.min(slice);
            if cheque_due
                && desired > pacer.prepaid + pacer.avg_price.saturating_mul(PREPAY_TOPUP_MIN_CHUNKS)
            {
                let units = desired - pacer.prepaid;
                if let Err(err) = emit_prepay(ctx, pacer, units).await {
                    tracing::debug!(peer=%ctx.peer_id, "prepay emit failed: {err}");
                }
            }
        } else {
            let unpaid = debt.saturating_sub(pacer.prepaid);
            let want = if finishing || halted {
                unpaid > 0 && cheque_due
            } else {
                unpaid >= t / 5 && cheque_due
            };
            if want {
                if let Err(err) = emit(ctx, pacer, unpaid).await {
                    tracing::debug!(peer=%ctx.peer_id, "cheque emit failed: {err}");
                    if finishing {
                        sweep_attempts += 1;
                        if sweep_attempts >= 3 {
                            let (residual, _) = pacer.mirror.snapshot();
                            let residual = residual.saturating_sub(pacer.prepaid);
                            tracing::warn!(peer=%ctx.peer_id, residual, "final sweep failed");
                            return residual;
                        }
                        tokio::time::sleep(Duration::from_secs(2)).await;
                    }
                }
            }
        }

        // Phase transitions.
        if !finishing && pending.is_none() && tasks.is_empty() && (bucket_drained || halted) {
            finishing = true;
        }
        if finishing && tasks.is_empty() {
            let (debt, _) = pacer.mirror.snapshot();
            if debt.saturating_sub(pacer.prepaid) == 0 {
                return 0;
            }
        }
        tokio::time::sleep(TICK).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn threshold_feed() -> watch::Receiver<Option<U256>> {
        watch::channel(None).1
    }

    /// Bee zeroes balance and surplus at every connect: a new connection
    /// must start with no credit and whatever λ we have on file.
    #[test]
    fn a_new_connection_starts_with_no_credit() {
        let p = Pacer::start(threshold_feed(), Some(1_210), None);
        assert_eq!(p.prepaid, 0);
        assert_eq!(p.lambda_ms, 1_210);
        assert_eq!(p.mirror.snapshot(), (0, 0));

        let unknown = Pacer::start(threshold_feed(), None, None);
        assert_eq!((unknown.prepaid, unknown.lambda_ms), (0, DEFAULT_LAMBDA_MS));
    }

    /// A connection that never closed still holds what it had not
    /// consumed, and its own measured λ wins over the one on file.
    #[test]
    fn a_warm_connection_keeps_its_own_credit() {
        let warm = Warm {
            lambda_ms: 900,
            surplus_units: 4_600_000,
        };
        let p = Pacer::start(threshold_feed(), Some(1_210), Some(warm));
        assert_eq!(p.prepaid, 4_600_000);
        assert_eq!(p.lambda_ms, 900);
    }

    #[test]
    fn opening_prepay_is_sized_to_the_work() {
        let price = DEFAULT_CHUNK_PRICE;
        // Nothing to do, nothing to pay.
        assert_eq!(opening_prepay_units(0, 0, price), 0);
        // A small bucket: exactly its chunks, not a fixed slice.
        assert_eq!(opening_prepay_units(1, 0, price), price);
        assert_eq!(opening_prepay_units(2, 0, price), 2 * price);
        // A big bucket: one slice, the drive loop tops up from there.
        assert_eq!(opening_prepay_units(250, 0, price), 250 * price);
        assert_eq!(opening_prepay_units(100_000, 0, price), 250 * price);
        assert_eq!(opening_prepay_units(usize::MAX, 0, u64::MAX), u64::MAX);
    }

    #[test]
    fn opening_prepay_counts_what_a_warm_connection_holds() {
        let price = DEFAULT_CHUNK_PRICE;
        // Enough already: no cheque.
        assert_eq!(opening_prepay_units(40, 40 * price, price), 0);
        assert_eq!(opening_prepay_units(40, 90 * price, price), 0);
        // Short by ten chunks or less: left to the drive loop and the
        // final sweep rather than a dust cheque.
        assert_eq!(opening_prepay_units(40, 30 * price, price), 0);
        assert_eq!(opening_prepay_units(40, 39 * price, price), 0);
        // Short by more: pay the difference only.
        assert_eq!(opening_prepay_units(40, 29 * price, price), 11 * price);
        assert_eq!(opening_prepay_units(1_000, 30 * price, price), 220 * price);
    }

    #[test]
    fn parked_surplus_of_an_empty_pool_is_zero() {
        assert_eq!(parked_surplus_units(&ConnPool::default()), 0);
    }

    #[test]
    fn setup_failures_add_up() {
        let c = SetupCounters::default();
        c.dial.fetch_add(30, Ordering::Relaxed);
        c.handshake.fetch_add(2, Ordering::Relaxed);
        c.overlay_mismatch.fetch_add(1, Ordering::Relaxed);
        let f = c.snapshot();
        assert_eq!(
            f,
            SetupFailures {
                dial: 30,
                handshake: 2,
                overlay_mismatch: 1
            }
        );
        assert_eq!(f.total(), 33);
    }
}
