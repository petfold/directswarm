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
//! 2. **Exposure control by the storer's own verdict.** A cheque
//!    counts as credit only once the storer has accepted it: bee ends
//!    the cheque stream cleanly only after it has credited the cheque
//!    (see [`crate::cheque`]). Until then the debt it pays stays in our
//!    mirror, so bee's worst-case ledger view — our mirror debt +
//!    reserved — is kept ≤ accepted credit + 1.05 × T, safely under
//!    bee's 1.25 × T disconnect limit. One cheque is out at a time.
//!    (Until 2026-12 the credit was assumed after a per-peer validation
//!    time λ, measured by pseudosettle probes or guessed.)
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
//!    measured service rate, cheque-validation time class (λ: how long
//!    the storer took to accept a cheque), last-known threshold, then
//!    RTT — slow validators are deprioritized, never refused.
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
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch};

use crate::bee_api::BeeApiFetcher;
use crate::cheque::{ChequeTrack, Settled, Verdict, VERDICT_TIMEOUT};
use crate::direct::{
    adopt_observed_addr, handshake_with_fallback_raw, mount_sinks, read_chequebook_issuable_raw,
    ChequeEmit, OverBudget,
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
/// Cheque cadence floor (stream setup + signature are not free).
const CHEQUE_MIN_INTERVAL: Duration = Duration::from_millis(500);
/// What the end-of-connection zero-debt probe asks for (see `growth.rs`
/// for the mechanism): small, so that a peer that does see debt settles
/// little of it from the time-based allowance.
const ZERO_PROBE_UNITS: u64 = 50_000;
/// Longest wait for the answer to that probe.
const ZERO_PROBE_TIMEOUT: Duration = Duration::from_secs(10);
/// How long a pseudosettle refresh may take. It is one small round trip
/// (about 0.2 s on mainnet); the fetch loop waits for it.
const REFRESH_TIMEOUT: Duration = Duration::from_secs(10);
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
    /// it removes per-cheque pacing entirely). The prepay counts once
    /// the storer has accepted it. The surplus lasts only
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
    /// Set from outside to end the run early and in order (the CLI
    /// sets it on Ctrl-C). From then on the run behaves as at its spend
    /// cap: no storer is dialed, no connection prepays or fetches on new
    /// credit, each uses up the credit it has paid for, pays what it
    /// consumed and closes. Unlike at the cap, what is not fetched then
    /// stays unfetched: nothing more goes to the fallback. The store
    /// and the cheque ledger are written out as at any run's end, so a
    /// later run on the same store goes on from there.
    pub stop: Option<Arc<AtomicBool>>,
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
    /// Cheques issued. Each ends as accepted, refused or unanswered.
    pub cheques_issued: u64,
    /// PLUR they added to what the chequebook has promised.
    pub cheque_plur: u128,
    /// Cheques the storer accepted: it holds them and has credited
    /// them. Only these count as paid.
    pub cheques_accepted: u64,
    /// Cheques whose stream the storer reset, or that were lost with
    /// the stream or the connection.
    pub cheques_refused: u64,
    /// Cheques the storer did not answer in time, or before the
    /// connection was given up.
    pub cheques_unanswered: u64,
    /// Time from each accepted cheque's write to the storer's accept
    /// (ms), unordered.
    pub cheque_accept_ms: Vec<u64>,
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
    /// Storers whose cheque-validation time (λ) was not on file and is
    /// now, from their accept of a cheque this run.
    pub lambdas_measured: u64,
    /// The run came within reach of its spend cap: from then on no
    /// storer was dialed and no connection prepaid or fetched on new
    /// credit. What was left went to the fallback (or was dropped, if
    /// the run is direct-only).
    pub spend_cap_reached: bool,
    /// The cap the run worked under: [`ScheduleOptions::max_issue_plur`],
    /// or what the chequebook could still promise when the run began,
    /// if that was less.
    pub spend_cap_plur: u64,
    /// The run was stopped from outside ([`ScheduleOptions::stop`])
    /// before it had everything.
    pub interrupted: bool,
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
    /// Connections at work on each bucket ([`WorkPool::join`]).
    members: Mutex<HashMap<u64, usize>>,
}

/// One connection's place among those at work on a bucket
/// ([`WorkPool::join`]), held from its dispatch until its fetching is
/// done.
struct Membership {
    pool: Arc<WorkPool>,
    prefix: u64,
}

impl Drop for Membership {
    fn drop(&mut self) {
        if let Ok(mut members) = self.pool.members.lock() {
            if let Some(n) = members.get_mut(&self.prefix) {
                *n = n.saturating_sub(1);
            }
        }
    }
}

impl WorkPool {
    fn new(buckets: HashMap<u64, Vec<[u8; 32]>>) -> Self {
        Self {
            buckets: Mutex::new(buckets),
            members: Mutex::new(HashMap::new()),
        }
    }

    fn pop(&self, prefix: u64) -> Option<[u8; 32]> {
        self.buckets.lock().ok()?.get_mut(&prefix)?.pop()
    }

    /// Count one more connection at work on the bucket, for as long as
    /// the returned value lives.
    fn join(pool: &Arc<Self>, prefix: u64) -> Membership {
        if let Ok(mut members) = pool.members.lock() {
            *members.entry(prefix).or_default() += 1;
        }
        Membership {
            pool: pool.clone(),
            prefix,
        }
    }

    /// How many of the bucket's next chunks one of its connections can
    /// expect to fetch: all that remain if it works the bucket alone,
    /// its equal share (rounded up) if other connections work it too.
    /// They all pop from the same pile, so what one prepays for, another
    /// may fetch: a prepayment sized for the whole pile by each of them
    /// would pay for the bucket several times over, and bee keeps what
    /// is left when a connection closes.
    fn share_chunks(&self, prefix: u64) -> u64 {
        let members = self
            .members
            .lock()
            .ok()
            .and_then(|m| m.get(&prefix).copied())
            .unwrap_or(0)
            .max(1);
        (self.remaining(prefix) as u64).div_ceil(members as u64)
    }

    fn remaining(&self, prefix: u64) -> usize {
        self.buckets
            .lock()
            .ok()
            .and_then(|b| b.get(&prefix).map(Vec::len))
            .unwrap_or(0)
    }

    /// What `storer` charges for the next `max_chunks` chunks of the
    /// bucket, in the order [`Self::pop`] hands them out. Bee's price
    /// is fixed by proximity, (31 − PO + 1) × 10,000 units, so it is
    /// known before a chunk is asked for.
    fn price_ahead(&self, prefix: u64, max_chunks: u64, storer: &[u8; 32]) -> u64 {
        let take = usize::try_from(max_chunks).unwrap_or(usize::MAX);
        self.buckets
            .lock()
            .ok()
            .and_then(|b| {
                b.get(&prefix).map(|chunks| {
                    chunks
                        .iter()
                        .rev()
                        .take(take)
                        .map(|addr| Accounting::peer_price(storer, addr))
                        .fold(0u64, u64::saturating_add)
                })
            })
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

    let (listed, needed) = still_needed(chunk_addrs, &store);
    report.chunks_total = listed;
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
    // The run's cap is the cap asked for or what the chequebook can
    // still promise, whichever is less: its final payments need room
    // under both. (A cheque beyond the chequebook's room is refused
    // where it is issued, `direct::emit_settlement_cheque`; without
    // this, that would hit a final payment.)
    let chequebook_room = chequebook_room(issuable, ledger.totals().1);
    let spend_cap = opts.max_issue_plur.min(chequebook_room);
    report.spend_cap_plur = spend_cap;
    if spend_cap < opts.max_issue_plur {
        tracing::warn!(
            chequebook_room,
            asked = opts.max_issue_plur,
            "the chequebook has less room than the spend cap asked for: the run's cap is the chequebook's room"
        );
    }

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
    let pool = Arc::new(WorkPool::new(buckets));

    // Shared result counters.
    let direct_bytes = Arc::new(AtomicU64::new(0));
    let direct_ok = Arc::new(AtomicU64::new(0));
    let cheques = Arc::new(AtomicU64::new(0));
    let cheque_plur = Arc::new(AtomicU64::new(0));
    let cheques_accepted = Arc::new(AtomicU64::new(0));
    let cheques_refused = Arc::new(AtomicU64::new(0));
    let cheques_unanswered = Arc::new(AtomicU64::new(0));
    let cheque_accept_ms = Arc::new(Mutex::new(Vec::<u64>::new()));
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
    // Raised from outside to end the run early (`ScheduleOptions::stop`).
    let stop = opts.stop.clone().unwrap_or_default();
    let fb_stop = stop.clone();
    // Chunks that the stop left unfetched.
    let left_by_stop = Arc::new(AtomicU64::new(0));
    let fb_left = left_by_stop.clone();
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
            // A stopped run leaves what it has not started on.
            if fb_stop.load(Ordering::Relaxed) {
                fb_left.fetch_add(1, Ordering::Relaxed);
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
    // Spend cap, run-wide: the flag that the first connection near the
    // cap raises, and what the connections have issued or still owe.
    // A cap (or a chequebook) without room for a single chunk: no
    // storer is dialed at all. Each would be greeted, asked whether
    // anything is owed, and left again.
    let no_room = !cap_buys_a_chunk(spend_cap);
    if no_room {
        tracing::info!(
            spend_cap,
            "the spend cap has no room for one chunk: no storer is dialed"
        );
    }
    let spend_capped = Arc::new(AtomicBool::new(no_room));
    let committed_plur = Arc::new(AtomicU64::new(0));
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
        max_issue_plur: spend_cap,
        pipeline: opts.start_depth.clamp(1, 32),
        store: store.clone(),
        fallback: fb_tx.clone(),
        peerstate: peerstate.clone(),
        prepay: opts.prepay,
        warm: None,
        park_into: warm_pool.clone(),
        surplus_forfeited: surplus_forfeited.clone(),
        surplus_kept: surplus_kept.clone(),
        setup: setup.clone(),
        wind_down: wind_down.clone(),
        spend_capped: spend_capped.clone(),
        committed_plur: committed_plur.clone(),
        direct_bytes: direct_bytes.clone(),
        direct_ok: direct_ok.clone(),
        cheques: cheques.clone(),
        cheque_plur: cheque_plur.clone(),
        cheques_accepted: cheques_accepted.clone(),
        cheques_refused: cheques_refused.clone(),
        cheques_unanswered: cheques_unanswered.clone(),
        cheque_accept_ms: cheque_accept_ms.clone(),
        refresh_units: refresh_units.clone(),
        opened: opened.clone(),
        zero_confirmed: zero_confirmed.clone(),
        lambdas_measured: lambdas_measured.clone(),
        member: None,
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

    // A stop from outside takes the same path as the spend cap: one
    // flag, and every connection winds down on what it has paid for.
    // (The dispatcher reads `stop` itself, so no storer is dialed in
    // the moment before this task has passed it on.) The task notes
    // whether it was the stop that raised the flag: only then the
    // report must not say that the cap was reached.
    let stop_raised_cap_flag = Arc::new(AtomicBool::new(false));
    {
        let stop = stop.clone();
        let capped = spend_capped.clone();
        let raised = stop_raised_cap_flag.clone();
        let done = sampler_stop.clone();
        tokio::spawn(async move {
            while !done.load(Ordering::Relaxed) {
                if stop.load(Ordering::Relaxed) {
                    if !capped.swap(true, Ordering::Relaxed) {
                        raised.store(true, Ordering::Relaxed);
                    }
                    tracing::info!(
                        "stop asked for: no more storers are dialed and no new credit is used; \
                         what is owed gets paid, the rest is left for a later run"
                    );
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        });
    }

    let mut residual = 0u64;
    loop {
        // Refill: every free slot goes to the currently most critical
        // bucket's best unused member (continuous replanning). Not once
        // the spend cap is near: a storer dialed then could not be paid.
        // (Before, only the connection at the cap stopped, and the
        // dispatcher went on dialing storers the run could not pay.)
        let mut batch = Vec::new();
        while inflight.len() + batch.len() < window
            && !wind_down.load(Ordering::Relaxed)
            && !spend_capped.load(Ordering::Relaxed)
            && !stop.load(Ordering::Relaxed)
        {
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
            // At work on the bucket from now on, while it is still
            // being dialed: the connections already there must not
            // prepay for the part of the bucket that this one will
            // fetch.
            args.member = Some(WorkPool::join(&pool, prefix));
            batch.push((prefix, rate, args));
        }
        // Started only now: every storer of this pass is at work on its
        // bucket before the first of them sizes its prepayment. (A
        // reused connection gets there without a single wait, and took
        // the whole bucket for its own.)
        for (prefix, rate, args) in batch {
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
    // The storers' part is over: what they sent and what they were
    // promised goes to disk now, not after the fallback's tail. That
    // tail can wait on the local node for a minute and more, and a
    // second Ctrl-C ends the process without the closing flush below.
    if let Err(err) = store.flush() {
        tracing::warn!("store flush: {err}");
    }
    if let Err(err) = ledger.flush() {
        tracing::warn!("ledger flush: {err}");
    }
    let stop_asked = stop.load(Ordering::Relaxed);
    // Chunks stranded in buckets whose every covering connection died.
    // A stopped run leaves them for a later run.
    let stranded = pool.drain_all();
    for addr in stranded {
        if stop_asked {
            left_by_stop.fetch_add(1, Ordering::Relaxed);
            continue;
        }
        if opts.direct_only {
            report.chunks_dropped_uncovered += 1;
        } else {
            let _ = fb_tx.send(addr);
        }
    }
    drop(fb_tx);
    let fb_fails = fb_handle.await.unwrap_or_default();
    // The stop may have come while the fallback was still at work.
    let stop_asked = stop_asked || stop.load(Ordering::Relaxed);
    // The ledger first: an error from the store must not keep a cheque
    // off the ledger's file. And loudly: with its file behind the
    // cheques that were sent, the next run's cheques are refused.
    if let Err(err) = ledger.flush() {
        tracing::error!("ledger flush: {err}");
        report.errors.push(format!(
            "the cheque ledger could not be written ({err}): its file is behind the cheques that were sent. Repair that before the next run"
        ));
    }
    store.flush()?;

    report.wall = started.elapsed();
    report.connections_opened =
        usize::try_from(opened.load(Ordering::Relaxed)).unwrap_or(usize::MAX);
    report.direct_bytes = direct_bytes.load(Ordering::Relaxed);
    report.fallback_bytes = fb_bytes.load(Ordering::Relaxed);
    report.chunks_from_direct = direct_ok.load(Ordering::Relaxed);
    report.chunks_from_fallback = fb_count.load(Ordering::Relaxed);
    report.cheques_issued = cheques.load(Ordering::Relaxed);
    report.cheque_plur = u128::from(cheque_plur.load(Ordering::Relaxed));
    report.cheques_accepted = cheques_accepted.load(Ordering::Relaxed);
    report.cheques_refused = cheques_refused.load(Ordering::Relaxed);
    report.cheques_unanswered = cheques_unanswered.load(Ordering::Relaxed);
    if let Ok(all) = cheque_accept_ms.lock() {
        report.cheque_accept_ms.clone_from(&all);
    }
    report.refresh_units = refresh_units.load(Ordering::Relaxed);
    report.residual_debt_units = residual;
    report.zero_confirmed_conns = zero_confirmed.load(Ordering::Relaxed);
    report.surplus_forfeited_units = surplus_forfeited.load(Ordering::Relaxed);
    report.surplus_kept_units = surplus_kept.load(Ordering::Relaxed);
    report.setup_failures = setup.snapshot();
    report.lambdas_measured = lambdas_measured.load(Ordering::Relaxed);
    // A stop raises the cap's flag too: the cap was reached only if
    // the flag is up for a reason of its own.
    report.spend_cap_reached =
        spend_capped.load(Ordering::Relaxed) && !stop_raised_cap_flag.load(Ordering::Relaxed);
    report.chunks_failed = (needed.len() as u64)
        .saturating_sub(report.chunks_from_direct + report.chunks_from_fallback)
        .saturating_sub(report.chunks_dropped_uncovered);
    // A stop that came when nothing was left to do cut nothing short,
    // and a chunk that failed for a reason of its own is not the stop's.
    report.interrupted = left_by_stop.load(Ordering::Relaxed) > 0;
    report.errors.extend(fb_fails);
    if report.connections_opened == 0
        && !selected_was_empty
        && !stop_asked
        && !report.spend_cap_reached
    {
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
    /// Raised by the first connection that finds the run near its spend
    /// cap. From then on no storer is dialed, and every connection
    /// spends no new money: no prepayment, and fetches only against
    /// credit it already holds ([`Pacer::budget_stop`]).
    spend_capped: Arc<AtomicBool>,
    /// PLUR that this run's connections have issued in cheques or still
    /// have to pay for what they consumed or have in flight: the money
    /// the run is committed to. New spending is measured against all
    /// of it, so that every final payment fits under the cap. Each
    /// connection keeps its own part current ([`Pacer::publish`]), as
    /// one figure, so that a debt turning into a cheque moves nothing.
    committed_plur: Arc<AtomicU64>,
    direct_bytes: Arc<AtomicU64>,
    direct_ok: Arc<AtomicU64>,
    cheques: Arc<AtomicU64>,
    cheque_plur: Arc<AtomicU64>,
    cheques_accepted: Arc<AtomicU64>,
    cheques_refused: Arc<AtomicU64>,
    cheques_unanswered: Arc<AtomicU64>,
    cheque_accept_ms: Arc<Mutex<Vec<u64>>>,
    refresh_units: Arc<AtomicU64>,
    opened: Arc<AtomicU64>,
    zero_confirmed: Arc<AtomicU64>,
    lambdas_measured: Arc<AtomicU64>,
    /// This connection's place among those at work on its bucket, from
    /// its dispatch until its fetching is done (or its setup fails).
    member: Option<Membership>,
}

/// Everything the settlement/pacing side of one connection shares.
struct Pacer {
    mirror: Arc<Mirror>,
    threshold_rx: watch::Receiver<Option<U256>>,
    /// This connection's cheques: the one that is out, what a retry is
    /// built on, and the verdicts so far.
    cheques: ChequeTrack,
    /// The storer left a cheque without any answer for the full wait.
    cheque_unanswered: bool,
    /// Announced exchange rate once known (spend projection).
    rate: u64,
    /// Units settled on this connection (accepted cheques + refreshes).
    settled_units: u64,
    /// Units of the cheques the storer has ACCEPTED on this connection,
    /// plus what a reused connection brought along: our credit at the
    /// storer. Mirror debt counts consumption; bee's view of our debt
    /// is mirror debt MINUS this. A cheque that is out, or was refused,
    /// is not in here.
    prepaid: u64,
    /// Units the time-based allowance settled; they came off the mirror
    /// debt.
    refreshed: u64,
    /// Rolling estimate of this bucket's per-chunk price.
    avg_price: u64,
    last_refresh: Option<Instant>,
    /// When a pseudosettle round trip last went out. Bee refuses a
    /// second one within the same second.
    last_refresh_sent: Option<Instant>,
    last_cheque: Option<Instant>,
    /// The run is near its spend cap (or the chequebook's balance): this
    /// connection spends no new money. It sends no prepayment, fetches
    /// only against credit the storer has already accepted, and pays
    /// what it has consumed.
    budget_stop: bool,
    /// This connection's part of [`ConnArgs::committed_plur`].
    published: u64,
    /// The storer left a refresh without any answer: the time-based
    /// allowance is not asked for on this connection again.
    refresh_dead: bool,
}

impl Pacer {
    /// Pacing state for one fetch over a connection.
    ///
    /// Bee zeroes a peer's balance and surplus at every connect, so a
    /// new connection (`warm_surplus` = `None`) holds no credit,
    /// whatever an earlier connection to the same peer left unconsumed.
    /// Only a connection that never closed still holds its own.
    fn start(
        threshold_rx: watch::Receiver<Option<U256>>,
        peer: PeerId,
        warm_surplus: Option<u64>,
    ) -> Self {
        Self {
            mirror: Arc::new(Mirror::default()),
            threshold_rx,
            cheques: ChequeTrack::new(peer),
            cheque_unanswered: false,
            rate: DEFAULT_RATE,
            settled_units: 0,
            prepaid: warm_surplus.unwrap_or(0),
            refreshed: 0,
            avg_price: DEFAULT_CHUNK_PRICE,
            last_refresh: None,
            last_refresh_sent: None,
            last_cheque: None,
            budget_stop: false,
            published: 0,
            refresh_dead: false,
        }
    }

    /// PLUR this connection has issued in cheques so far, accepted or
    /// not.
    fn issued_plur(&self) -> u64 {
        u64::try_from(self.cheques.tally.issued_plur).unwrap_or(u64::MAX)
    }

    /// Tell the run what this connection is committed to: what it has
    /// issued, and `owed_units` still to pay at its storer's rate.
    /// `shared` holds the sum over the run's connections. Paying a debt
    /// moves it from the one part to the other and leaves the sum as it
    /// is. A connection that ends leaves what it issued in the sum.
    fn publish(&mut self, shared: &AtomicU64, owed_units: u64) {
        let plur = self
            .issued_plur()
            .saturating_add(owed_units.saturating_mul(self.rate));
        if plur >= self.published {
            shared.fetch_add(plur - self.published, Ordering::SeqCst);
        } else {
            shared.fetch_sub(self.published - plur, Ordering::SeqCst);
        }
        self.published = plur;
    }

    fn threshold(&self) -> u64 {
        self.threshold_rx
            .borrow()
            .as_ref()
            .map_or(DEFAULT_THRESHOLD, |t| {
                u64::try_from(*t).unwrap_or(DEFAULT_THRESHOLD)
            })
    }

    /// Consumption that no accepted cheque covers.
    fn unpaid(&self) -> u64 {
        self.mirror.snapshot().0.saturating_sub(self.prepaid)
    }

    /// Units that this connection will still have to pay with money not
    /// yet issued: what it consumed and has in flight, less the credit
    /// its storer accepted, less the cheque that is out, less a cheque
    /// that was not accepted and awaits its retry. The amount of both
    /// is in the run's issued total already: counted here too, a
    /// refusal would take the same room under the spend cap twice.
    fn owed(&self) -> u64 {
        let (consumed, in_flight) = self.mirror.snapshot();
        consumed.saturating_add(in_flight).saturating_sub(
            self.prepaid
                .saturating_add(self.cheques.inflight_units())
                .saturating_add(self.cheques.retry_units()),
        )
    }

    /// A verdict came in: an accepted cheque becomes credit, and only
    /// an accepted one.
    fn credit(&mut self, settled: &Settled) {
        self.prepaid = self.prepaid.saturating_add(settled.credit_units);
        self.settled_units = self.settled_units.saturating_add(settled.credit_units);
        if settled.verdict == Verdict::Unanswered {
            self.cheque_unanswered = true;
        }
    }

    /// Take the verdict on the cheque that is out, if it is in.
    fn take_verdict(&mut self) {
        if let Some(settled) = self.cheques.poll() {
            self.credit(&settled);
        }
    }

    /// Wait up to `limit` for the verdict on the cheque that is out.
    async fn wait_verdict(&mut self, limit: Duration) {
        if let Some(settled) = self.cheques.wait(limit).await {
            self.credit(&settled);
        }
    }

    /// Exposure gate for one more reservation of `price` units:
    /// mirror debt + reserved + price ≤ accepted credit + 1.05 × T.
    /// A cheque that is out adds nothing here until the storer has
    /// accepted it: until then the storer counts the old debt too.
    ///
    /// Near the spend cap ([`Self::budget_stop`]) the threshold is not
    /// used: a fetch on the storer's credit is a debt to pay later, and
    /// there is no money left to promise. Credit already accepted is
    /// still used up, so that it is not forfeited.
    fn admit(&mut self, price: u64) -> bool {
        let on_credit = if self.budget_stop {
            0
        } else {
            self.threshold().saturating_mul(105) / 100
        };
        let limit = self.prepaid.saturating_add(on_credit);
        self.mirror.try_reserve(price, limit)
    }
}

/// Chunks ahead that a prepayment covers: one slice at most
/// ([`PREPAY_SLICE_CHUNKS`]), and of a bucket that other connections
/// work too, only this connection's share ([`WorkPool::share_chunks`]).
fn prepay_horizon(pool: &WorkPool, prefix: u64) -> u64 {
    PREPAY_SLICE_CHUNKS.min(pool.share_chunks(prefix))
}

/// PLUR the chequebook can still promise: what it can pay in all
/// (`issuable`: its balance plus what was cashed) less what its cheques
/// come to (`promised`).
fn chequebook_room(issuable: U256, promised: U256) -> u64 {
    u64::try_from(issuable.saturating_sub(promised)).unwrap_or(u64::MAX)
}

/// Share of the spend cap that prepayments and fetches on credit may
/// use up. The rest is kept for what the estimate misses: a storer's
/// one-time deduction, and consumption between two looks at the books.
const SPEND_CAP_REACH_PERCENT: u128 = 92;

/// Units of new money the run still has room for under its spend cap:
/// the cap's usable share, less what the run is committed to (issued,
/// or still to pay: [`ConnArgs::committed_plur`]).
fn room_under_cap(rate: u64, committed_plur: u64, cap_plur: u64) -> u64 {
    let ceiling = u128::from(cap_plur) * SPEND_CAP_REACH_PERCENT / 100;
    let room = ceiling.saturating_sub(u128::from(committed_plur)) / u128::from(rate.max(1));
    u64::try_from(room).unwrap_or(u64::MAX)
}

/// How many different addresses the list names, and what a run has to
/// fetch of them: not what the store already holds (resume), and each
/// address once. A file can hold the same chunk many times; a list
/// that names it twice had it fetched and paid for twice, or left it
/// counted as missing for good.
fn still_needed(chunk_addrs: Vec<[u8; 32]>, store: &ChunkStore) -> (usize, Vec<[u8; 32]>) {
    let mut seen = std::collections::HashSet::new();
    let needed = chunk_addrs
        .into_iter()
        .filter(|a| seen.insert(*a) && !store.contains(a))
        .collect();
    (seen.len(), needed)
}

/// The cap's usable share pays for at least one chunk at the usual
/// price and rate. A run under a cap that does not has no use for a
/// storer: it dials none ([`ScheduleReport::spend_cap_plur`] is the
/// cap it worked under).
#[must_use]
pub fn cap_buys_a_chunk(cap_plur: u64) -> bool {
    room_under_cap(DEFAULT_RATE, 0, cap_plur) >= DEFAULT_CHUNK_PRICE
}

/// What the run is committed to fits in the spend cap's usable share.
fn fits_under_cap(committed_plur: u64, cap_plur: u64) -> bool {
    u128::from(committed_plur) <= u128::from(cap_plur) * SPEND_CAP_REACH_PERCENT / 100
}

/// What to prepay of `wanted` units when the spend cap has room for
/// `room`: all of it, or what fits if that is still worth a cheque
/// ([`PREPAY_TOPUP_MIN_CHUNKS`] chunks at `price`), or nothing.
fn prepay_within(wanted: u64, room: u64, price: u64) -> u64 {
    if room >= wanted {
        wanted
    } else if room >= price.saturating_mul(PREPAY_TOPUP_MIN_CHUNKS) {
        room
    } else {
        0
    }
}

/// Units to prepay before a connection starts on its bucket: `target`,
/// the storer's price for the work in sight (at most one slice of it,
/// [`WorkPool::price_ahead`]), less what the connection already holds.
/// Sized to the work, and priced chunk by chunk, because a prepayment
/// left unconsumed is forfeited when the connection closes. (Until
/// 2026-12 every chunk was assumed to cost [`DEFAULT_CHUNK_PRICE`]; at
/// depth 10 that overpaid by 8–9%.) A connection that already holds
/// credit tops up only when it is short by more than
/// [`PREPAY_TOPUP_MIN_CHUNKS`] chunks at `price`.
fn opening_prepay_units(target: u64, held: u64, price: u64) -> u64 {
    if held == 0 {
        target
    } else if target > held.saturating_add(price.saturating_mul(PREPAY_TOPUP_MIN_CHUNKS)) {
        target - held
    } else {
        0
    }
}

/// Units to top a prepay of `prepaid` up by, towards `desired`, in the
/// middle of a bucket.
///
/// No dust cheques: a shortfall of up to [`PREPAY_TOPUP_MIN_CHUNKS`]
/// chunks is left to the final sweep, which the payment threshold lets
/// the connection reach. But a chunk that the exposure gate holds back
/// (`held_back`) can't wait for the sweep: it needs the credit now,
/// whatever the amount. (Before 2026-12 the time-based allowance
/// bridged that case. A connection with a cheque that was not accepted
/// no longer draws on it, and would stall here.)
fn top_up_units(desired: u64, prepaid: u64, price: u64, held_back: bool) -> u64 {
    let shortfall = desired.saturating_sub(prepaid);
    if held_back || shortfall > price.saturating_mul(PREPAY_TOPUP_MIN_CHUNKS) {
        shortfall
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
                warm_surplus: Some(w.surplus_units),
            },
        )
        .await;
    }
    // Near the spend cap a storer dialed now could not be paid.
    if a.spend_capped.load(Ordering::Relaxed) {
        return 0;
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
                        // The dial failed outright (refused, unreachable,
                        // another peer at the address). Ending this task
                        // tells the waiting side at once; before, the
                        // storer's slot stayed taken for the whole dial
                        // timeout.
                        Some(SwarmEvent::OutgoingConnectionError { peer_id: Some(p), error, .. })
                            if p == peer_id && est_tx.is_some() =>
                        {
                            // libp2p words this over several lines.
                            let why = error.to_string().replace('\n', " ");
                            tracing::debug!(%peer_id, "dial failed: {why}");
                            alive.store(false, Ordering::Relaxed);
                            break;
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

    // No connection within the timeout, or the dial failed (the swarm
    // task then ends without a word), or that task is gone.
    if !matches!(tokio::time::timeout(DIAL_TIMEOUT, est_rx).await, Ok(Ok(()))) {
        let _ = bye_tx.send(());
        a.setup.dial.fetch_add(1, Ordering::Relaxed);
        tracing::debug!(
            %peer_id,
            waited_ms = u64::try_from(dial_started.elapsed().as_millis()).unwrap_or(u64::MAX),
            "no connection"
        );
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
            warm_surplus: None,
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
    /// Unconsumed prepay a reused connection still holds; `None` on a
    /// connection that was just dialed.
    warm_surplus: Option<u64>,
}

/// Fetch + settle over an established connection, then park or close.
#[allow(clippy::too_many_lines)]
async fn run_established(mut a: ConnArgs, e: Established) -> u64 {
    let member = a.member.take();
    let Established {
        control,
        peer_id,
        remote_overlay,
        beneficiary,
        alive,
        bye_tx,
        threshold_rx,
        warm_surplus,
    } = e;
    let known = a.peerstate.get(&remote_overlay);
    // The pacer keeps the connection's own threshold feed; a reused
    // connection also keeps its unconsumed prepay.
    let mut pacer = Pacer::start(threshold_rx, peer_id, warm_surplus);
    let mut ctx = ConnCtx {
        control,
        peer_id,
        overlay: remote_overlay,
        beneficiary,
        a: &a,
        alive: alive.clone(),
    };

    // Prepay mode: send the opening slice NOW. The storer checks it
    // while the first chunks, admitted within the payment threshold,
    // are already on their way; the drive loop takes its verdict.
    if ctx.a.prepay {
        let prefix = ctx.a.storer.prefix;
        let horizon = prepay_horizon(&ctx.a.pool, prefix);
        let in_sight = ctx.a.pool.price_ahead(prefix, horizon, &ctx.overlay);
        let wanted = opening_prepay_units(in_sight, pacer.prepaid, pacer.avg_price);
        tracing::debug!(
            peer=%ctx.peer_id,
            wanted,
            chunks = horizon,
            bucket_left = ctx.a.pool.remaining(prefix),
            whole_slice = ctx.a.pool.price_ahead(prefix, PREPAY_SLICE_CHUNKS, &ctx.overlay),
            "opening prepay"
        );
        send_prepay(&mut ctx, &mut pacer, wanted).await;
    }

    // Main fetch + settle loop.
    let flow_started = Instant::now();
    let residual = drive(&mut ctx, &mut pacer).await;
    let flow_secs = flow_started.elapsed().as_secs_f64();
    drop(member);
    // Nothing more will be paid here: only what this connection issued
    // stays in the run's total.
    pacer.publish(&ctx.a.committed_plur, 0);
    // A cheque still out here went down with its connection.
    pacer.cheques.abandon();
    // direct_ok is global, and a per-connection count would race with
    // siblings, so estimate from the mirror instead: consumed units /
    // avg price ≈ chunks served by THIS connection.
    let (debt_end, _) = pacer.mirror.snapshot();
    let consumed_units = debt_end.saturating_add(pacer.refreshed);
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

    // Bee-side zero confirmation (only meaningful on a live conn). No
    // wait before it: every cheque this connection counts as paid has
    // the storer's accept, and bee credits a cheque before it gives
    // that.
    let mut confirmed = false;
    if residual == 0 && alive.load(Ordering::Relaxed) {
        confirmed = confirm_zero_debt(&mut ctx, &mut pacer).await;
        if confirmed {
            a.zero_confirmed.fetch_add(1, Ordering::Relaxed);
        }
    }
    // Prepaid and not consumed. It stays ours only while this
    // connection stays open, and we count on it in the next fetch only
    // if the peer has just confirmed that it sees no debt.
    let leftover = pacer.prepaid.saturating_sub(debt_end);
    let carried = if confirmed { leftover } else { 0 };
    tracing::debug!(
        peer=%ctx.peer_id,
        consumed = debt_end,
        credit = pacer.prepaid,
        leftover,
        cheques = pacer.cheques.tally.issued,
        residual,
        confirmed,
        "connection done"
    );

    // What became of this connection's cheques.
    let tally = &pacer.cheques.tally;
    a.cheques.fetch_add(tally.issued, Ordering::Relaxed);
    a.cheque_plur.fetch_add(
        u64::try_from(tally.issued_plur).unwrap_or(u64::MAX),
        Ordering::Relaxed,
    );
    a.cheques_accepted
        .fetch_add(tally.accepted, Ordering::Relaxed);
    a.cheques_refused
        .fetch_add(tally.refused, Ordering::Relaxed);
    a.cheques_unanswered
        .fetch_add(tally.unanswered, Ordering::Relaxed);
    if let Ok(mut all) = a.cheque_accept_ms.lock() {
        all.extend_from_slice(&tally.accept_ms);
    }
    // The storer's cheque-validation time, as it showed on this
    // connection: its slowest accept, or the full wait if it left a
    // cheque unanswered.
    let validation_ms = if pacer.cheque_unanswered {
        Some(u64::try_from(VERDICT_TIMEOUT.as_millis()).unwrap_or(u64::MAX))
    } else {
        tally.accept_ms.iter().max().copied()
    };
    if validation_ms.is_some() && known.and_then(|k| k.lambda_ms).is_none() {
        a.lambdas_measured.fetch_add(1, Ordering::Relaxed);
    }
    a.peerstate.record(
        &remote_overlay,
        &crate::peerstate::PeerObservation {
            threshold: pacer.threshold(),
            lambda_ms: validation_ms,
            settled_units_delta: pacer.settled_units,
            service_cps_x10: rate_cps_x10,
            clean_close: residual == 0 && confirmed,
        },
    );
    // Daemon-warm: park a healthy, settled connection for the next
    // fetch instead of hanging up. Not one that has a cheque without an
    // accept: the next fetch would start from books that may be wrong.
    if let Some(pool) = &a.park_into {
        if residual == 0 && alive.load(Ordering::Relaxed) && pacer.cheques.clean() {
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

/// Send one cheque for `units` under the global spend cap: a prepay or
/// top-up (bee books what it does not owe yet as our surplus, ours for
/// as long as this connection stays open) or the payment of debt, which
/// are the same thing on the wire and in the books.
///
/// Nothing is credited here. The units become credit when the storer
/// accepts the cheque ([`Pacer::take_verdict`]); until then consumption
/// shows as mirror debt against `pacer.prepaid`, as bee still sees it.
/// A cheque that can't be sent counts as an attempt
/// ([`crate::cheque`]).
async fn send_cheque(ctx: &mut ConnCtx<'_>, pacer: &mut Pacer, units: u64) {
    let sent = pacer
        .cheques
        .send(ChequeEmit {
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
        .await;
    // After a failure too: the next attempt waits its turn.
    pacer.last_cheque = Some(Instant::now());
    match sent {
        Ok(outcome) => pacer.rate = u64::try_from(outcome.rate).unwrap_or(DEFAULT_RATE),
        Err(err) => {
            // Our own limit, not the storer's answer: a smaller cheque
            // (the payment of what was consumed) may still fit.
            if err.downcast_ref::<OverBudget>().is_some() {
                stop_spending(ctx, pacer, "a cheque did not fit under the cap");
            }
            tracing::debug!(peer=%ctx.peer_id, units, "cheque not sent: {err:#}");
        }
    }
}

/// The run is near its spend cap: this connection spends no new money
/// from here on, and neither does any other ([`ConnArgs::spend_capped`]).
fn stop_spending(ctx: &ConnCtx<'_>, pacer: &mut Pacer, why: &str) {
    pacer.budget_stop = true;
    if !ctx.a.spend_capped.swap(true, Ordering::Relaxed) {
        tracing::info!(
            peer=%ctx.peer_id,
            why,
            "spend cap near: no more storers are dialed and no new credit is used; \
             what is owed gets paid, the rest goes to the fallback"
        );
    }
}

/// Prepay or top up by `wanted` units, as far as the spend cap has room
/// for it once every open connection's final payment is set aside
/// ([`room_under_cap`], [`prepay_within`]). Less room than that means
/// the run is near its cap.
///
/// The amount is set aside in the run's unpaid total before the cheque
/// is issued, so that two connections can not take the same room.
async fn send_prepay(ctx: &mut ConnCtx<'_>, pacer: &mut Pacer, wanted: u64) {
    if wanted == 0 || pacer.budget_stop {
        return;
    }
    if ctx.a.spend_capped.load(Ordering::Relaxed) {
        pacer.budget_stop = true;
        return;
    }
    // A cheque that was not accepted is issued already: its retry
    // credits `again` units without new money. Only what goes beyond
    // them needs room under the cap.
    let again = pacer.cheques.retry_units().min(wanted);
    let wanted_new = wanted - again;
    // Room beyond what this connection has set aside for its debt: the
    // prepayment pays that too.
    let owed = pacer.owed();
    let without_my_debt = ctx
        .a
        .committed_plur
        .load(Ordering::SeqCst)
        .saturating_sub(pacer.published)
        .saturating_add(pacer.issued_plur());
    let room = room_under_cap(pacer.rate, without_my_debt, ctx.a.max_issue_plur);
    let new_units = prepay_within(wanted_new, room, pacer.avg_price);
    if new_units < wanted_new {
        stop_spending(ctx, pacer, "no room for a prepayment");
    }
    let units = again + new_units;
    if units == 0 {
        return;
    }
    pacer.publish(&ctx.a.committed_plur, new_units.max(owed));
    if !fits_under_cap(
        ctx.a.committed_plur.load(Ordering::SeqCst),
        ctx.a.max_issue_plur,
    ) {
        // Another connection took the room in the same instant.
        pacer.publish(&ctx.a.committed_plur, owed);
        stop_spending(ctx, pacer, "no room for a prepayment");
        return;
    }
    send_cheque(ctx, pacer, units).await;
    // Issued now, or not sent at all: either way the figure is right
    // again.
    pacer.publish(&ctx.a.committed_plur, pacer.owed());
}

/// Settle debt that no cheque covers from the time-based allowance, on
/// bee's cadence.
///
/// Not while a cheque is out: bee still counts the debt that cheque
/// pays, and a refresh would settle part of it a second time. And not
/// after a cheque that was not accepted: that debt is paid by the
/// retry or it stays unpaid and is reported. The allowance is not a
/// way around a payment the storer refused.
///
/// With a time limit. (Until 2026-12-11 there was none: a storer that
/// opened the stream and never answered held this connection for good,
/// and with it the end of the whole run.) After one refresh without an
/// answer the allowance is not asked for on this connection again: what
/// it would have settled is paid by cheque. If the storer did book the
/// refresh, that cheque pays a little too much: its gain, not its loss.
async fn refresh(ctx: &mut ConnCtx<'_>, pacer: &mut Pacer) {
    if !pacer.refresh_dead && pacer.cheques.clean() && pacer.unpaid() > 0 {
        let answer = tokio::time::timeout(
            REFRESH_TIMEOUT,
            ant_p2p::pseudosettle::refresh_peer(&mut ctx.control, ctx.peer_id),
        )
        .await;
        pacer.last_refresh_sent = Some(Instant::now());
        match answer {
            Ok(Ok(ok)) => {
                if ok.accepted > 0 {
                    pacer.mirror.credit(ok.accepted);
                    pacer.refreshed = pacer.refreshed.saturating_add(ok.accepted);
                    pacer.settled_units = pacer.settled_units.saturating_add(ok.accepted);
                    ctx.a
                        .refresh_units
                        .fetch_add(ok.accepted, Ordering::Relaxed);
                }
            }
            Ok(Err(_)) => {}
            Err(_) => {
                pacer.refresh_dead = true;
                tracing::warn!(
                    peer=%ctx.peer_id,
                    "refresh: no answer in time; the time allowance is not used on this connection any more"
                );
            }
        }
    }
    pacer.last_refresh = Some(Instant::now());
}

/// Ask the peer whether it sees any debt of ours: one small pseudosettle
/// round trip, which bee answers with `min(asked, allowance, its view
/// of our debt)`. Zero means it sees none.
///
/// A positive answer means bee saw debt that our books do not show, and
/// took that much of the time-based allowance for it: reported, counted
/// as refresh units, never as a confirmation. A round trip that fails
/// is tried once more.
async fn confirm_zero_debt(ctx: &mut ConnCtx<'_>, pacer: &mut Pacer) -> bool {
    for _ in 0..2 {
        if let Some(wait) = pacer
            .last_refresh_sent
            .and_then(|at| REFRESH_MIN_INTERVAL.checked_sub(at.elapsed()))
        {
            tokio::time::sleep(wait).await;
        }
        let answer = tokio::time::timeout(
            ZERO_PROBE_TIMEOUT,
            refresh_probe(&mut ctx.control, ctx.peer_id, ZERO_PROBE_UNITS),
        )
        .await;
        pacer.last_refresh_sent = Some(Instant::now());
        match answer {
            Ok(Ok(0)) => {
                tracing::debug!(peer=%ctx.peer_id, "zero-debt probe: the peer sees no debt");
                return true;
            }
            Ok(Ok(units)) => {
                pacer.settled_units = pacer.settled_units.saturating_add(units);
                ctx.a.refresh_units.fetch_add(units, Ordering::Relaxed);
                tracing::warn!(
                    peer=%ctx.peer_id,
                    units,
                    credit = pacer.prepaid,
                    consumed = pacer.mirror.snapshot().0,
                    "zero-debt probe: the peer saw debt that our books do not show"
                );
                return false;
            }
            Ok(Err(err)) => {
                tracing::debug!(peer=%ctx.peer_id, "zero-debt probe failed: {err:#}");
            }
            Err(_) => tracing::debug!(peer=%ctx.peer_id, "zero-debt probe: no answer"),
        }
        if !ctx.alive.load(Ordering::Relaxed) {
            return false;
        }
    }
    false
}

/// The per-connection fetch + settle loop. Pulls work from the shared
/// bucket, admits fetches under the exposure gate, refreshes on
/// cadence, sends one cheque at a time and takes the storer's verdict
/// on each, and finishes with a zero-debt sweep. Returns residual
/// unsettled units: what was consumed and no accepted cheque covers.
#[allow(clippy::too_many_lines)]
async fn drive(ctx: &mut ConnCtx<'_>, pacer: &mut Pacer) -> u64 {
    let mut tasks: tokio::task::JoinSet<()> = tokio::task::JoinSet::new();
    let mut pending: Option<[u8; 32]> = None;
    // Near the spend cap, with no credit left for the next chunk: this
    // connection fetches nothing more.
    let mut out_of_money = false;
    let mut bucket_drained = false;
    let mut finishing = false;
    loop {
        pacer.take_verdict();
        if !ctx.alive.load(Ordering::Relaxed) {
            // Peer hung up: in-flight tasks fail over on their own;
            // whatever debt remains is unpayable now. The stream of a
            // cheque that was out ended with the connection, so its
            // verdict is in or about to be.
            while tasks.join_next().await.is_some() {}
            if let Some(addr) = pending.take() {
                let _ = ctx.a.fallback.send(addr);
            }
            pacer.wait_verdict(Duration::from_millis(500)).await;
            return pacer.unpaid();
        }

        // Spend cap, run-wide. Every connection says what it has issued
        // and still has to pay; once the sum comes near the cap, no
        // connection spends new money, and room is left for every final
        // payment (a guard that blocks the final settlement strands
        // debt). A fetch on credit sets its price aside before it goes
        // out (see the admission below), so the connections can not
        // owe more together than the cap has room for.
        pacer.publish(&ctx.a.committed_plur, pacer.owed());
        if !pacer.budget_stop {
            if ctx.a.spend_capped.load(Ordering::Relaxed) {
                pacer.budget_stop = true;
            } else if room_under_cap(
                pacer.rate,
                ctx.a.committed_plur.load(Ordering::SeqCst),
                ctx.a.max_issue_plur,
            ) == 0
            {
                stop_spending(ctx, pacer, "issued and owed reach the cap's usable share");
            }
        }
        // A storer that can't be paid is not used.
        let halted = ctx.a.wind_down.load(Ordering::Relaxed) || pacer.cheques.gave_up();
        if halted {
            if let Some(addr) = pending.take() {
                let _ = ctx.a.fallback.send(addr);
            }
        }

        // Admit new fetches.
        while !finishing && !halted && !out_of_money && tasks.len() < ctx.a.pipeline {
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
            // A fetch on credit is money to pay later: it is set aside
            // under the spend cap before the fetch goes out. If it does
            // not fit with what every other connection owes, the fetch
            // is not made. (Near the cap `admit` lets through only what
            // accepted credit covers: nothing to set aside.)
            if !pacer.budget_stop {
                let before = pacer.published;
                pacer.publish(&ctx.a.committed_plur, pacer.owed());
                if pacer.published > before
                    && !fits_under_cap(
                        ctx.a.committed_plur.load(Ordering::SeqCst),
                        ctx.a.max_issue_plur,
                    )
                {
                    pacer.mirror.release(price);
                    pacer.publish(&ctx.a.committed_plur, pacer.owed());
                    stop_spending(ctx, pacer, "no room for a fetch on credit");
                    pending = Some(addr);
                    break;
                }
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

        // Near the cap a chunk that accepted credit does not cover is
        // not fetched. Once nothing can change that (no cheque out whose
        // accept would be credit, none that was refused and is to be
        // sent again, no fetch in flight whose failure would give its
        // reservation back), the chunk goes to the fallback and this
        // connection has done its part of the bucket.
        if pacer.budget_stop
            && !out_of_money
            && pending.is_some()
            && tasks.is_empty()
            && !pacer.cheques.busy()
            && !pacer.cheques.retry_pending()
        {
            if let Some(addr) = pending.take() {
                let _ = ctx.a.fallback.send(addr);
            }
            out_of_money = true;
            tracing::debug!(peer=%ctx.peer_id, "spend cap near: no credit for the next chunk, fetching stopped");
        }

        // Settle: refresh cadence, then cheque policy. One cheque at a
        // time: the next goes out once the verdict on the last is in.
        if pacer
            .last_refresh
            .is_none_or(|at| at.elapsed() >= REFRESH_MIN_INTERVAL)
        {
            refresh(ctx, pacer).await;
        }
        let (debt, in_flight) = pacer.mirror.snapshot();
        let t = pacer.threshold();
        let cheque_due = pacer.cheques.ready()
            && pacer
                .last_cheque
                .is_none_or(|at| at.elapsed() >= CHEQUE_MIN_INTERVAL);
        if ctx.a.prepay && !finishing && !halted && !pacer.budget_stop {
            // Prepay/top-up toward: consumed + what is in sight, each
            // chunk at this storer's price for it. In sight are the
            // fetches in flight (the mirror's reserved units), the chunk
            // the gate holds back, and the next chunks of the bucket: at
            // most one slice, and only this connection's share if others
            // work the bucket too. Converges to the exact consumed
            // amount as the bucket drains, so nothing is left over at
            // close.
            let held_back = pending.map_or(0, |addr| Accounting::peer_price(&ctx.overlay, &addr));
            let prefix = ctx.a.storer.prefix;
            let ahead =
                ctx.a
                    .pool
                    .price_ahead(prefix, prepay_horizon(&ctx.a.pool, prefix), &ctx.overlay);
            let desired = debt
                .saturating_add(in_flight)
                .saturating_add(held_back)
                .saturating_add(ahead);
            let units = top_up_units(desired, pacer.prepaid, pacer.avg_price, pending.is_some());
            if cheque_due {
                send_prepay(ctx, pacer, units).await;
            }
        } else {
            let unpaid = debt.saturating_sub(pacer.prepaid);
            // A cheque that was not accepted is money issued already, and
            // any payment now is that cheque again, in full (a cheque
            // never goes below what is issued). So while a chunk waits
            // for credit, the retry goes out whatever is owed, and the
            // credit it brings is used: near the cap it is the only
            // credit left to fetch with. (Until 2026-12-11 the connection
            // gave its chunk away first, then paid the whole refused
            // prepayment for the few chunks it had fetched.)
            let again = pacer.cheques.retry_units();
            let retry_for_work = again > 0 && pending.is_some() && !finishing && !halted;
            let want = if finishing || halted {
                unpaid > 0
            } else {
                unpaid >= t / 5 || retry_for_work
            };
            if want && cheque_due {
                let units = if retry_for_work {
                    unpaid.max(again)
                } else {
                    unpaid
                };
                send_cheque(ctx, pacer, units).await;
            }
        }

        // Phase transitions.
        if !finishing
            && pending.is_none()
            && tasks.is_empty()
            && (bucket_drained || halted || out_of_money)
        {
            finishing = true;
        }
        // Done once no fetch and no cheque is out, and either nothing
        // is owed or paying has stopped: the storer left too many
        // cheques without an accept, or our own spend cap refused them.
        if finishing && tasks.is_empty() && !pacer.cheques.busy() {
            let unpaid = pacer.unpaid();
            if unpaid == 0 {
                return 0;
            }
            if pacer.cheques.gave_up() {
                tracing::warn!(
                    peer=%ctx.peer_id,
                    residual = unpaid,
                    "final sweep failed: no cheque for it was accepted, or none fitted under the spend cap"
                );
                return unpaid;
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

    fn peer() -> PeerId {
        PeerId::random()
    }

    /// Bee zeroes balance and surplus at every connect: a new connection
    /// must start with no credit.
    #[test]
    fn a_new_connection_starts_with_no_credit() {
        let p = Pacer::start(threshold_feed(), peer(), None);
        assert_eq!(p.prepaid, 0);
        assert_eq!(p.mirror.snapshot(), (0, 0));
        assert_eq!(p.unpaid(), 0);
        assert!(p.cheques.clean());
    }

    /// A connection that never closed still holds what it had not
    /// consumed.
    #[test]
    fn a_warm_connection_keeps_its_own_credit() {
        let p = Pacer::start(threshold_feed(), peer(), Some(4_600_000));
        assert_eq!(p.prepaid, 4_600_000);
    }

    /// Fill `p`'s mirror with `units` of consumption.
    fn consume(p: &Pacer, units: u64) {
        assert!(p.mirror.try_reserve(units, u64::MAX));
        p.mirror.apply(units);
    }

    /// The gate with no credit: the payment threshold and 5% is all a
    /// connection may run up.
    #[test]
    fn without_credit_the_gate_is_the_threshold() {
        let mut p = Pacer::start(threshold_feed(), peer(), None);
        let limit = DEFAULT_THRESHOLD * 105 / 100;
        consume(&p, limit - 10);
        assert!(p.admit(10));
        assert!(!p.admit(1), "the threshold is used up");
    }

    /// A cheque is credit from the storer's accept on, not from its
    /// write: until the accept, bee counts the old debt.
    #[tokio::test]
    async fn a_cheque_is_credit_only_once_the_storer_accepted_it() {
        let mut p = Pacer::start(threshold_feed(), peer(), None);
        let limit = DEFAULT_THRESHOLD * 105 / 100;
        consume(&p, limit);
        assert!(!p.admit(1));

        // A prepay for 5M units is written, and the storer's answer is
        // still to come.
        let (answer, storer) = tokio::sync::oneshot::channel::<Result<(), &'static str>>();
        p.cheques.put_out_for_test(
            5_000_000,
            async move { storer.await.unwrap_or(Err("gone")) },
        );
        p.take_verdict();
        assert_eq!(p.prepaid, 0, "written is not accepted");
        assert!(
            !p.admit(1),
            "no fetching on credit the storer has not given"
        );
        assert_eq!(p.unpaid(), limit);

        // The storer accepts.
        answer.send(Ok(())).unwrap();
        p.wait_verdict(Duration::from_secs(5)).await;
        assert_eq!(p.prepaid, 5_000_000);
        assert_eq!(p.settled_units, 5_000_000);
        assert_eq!(p.unpaid(), 0);
        assert!(p.admit(230_000));
        assert!(p.cheques.clean());
    }

    /// A refused cheque stays in what the run has issued, and its retry
    /// adds nothing to that. What it was to pay must not count as money
    /// still to find: the same room under the cap would be taken twice,
    /// and the cap's flag could go up for a run that has room.
    #[tokio::test]
    async fn what_a_refused_cheque_was_to_pay_is_not_owed_a_second_time() {
        let mut p = Pacer::start(threshold_feed(), peer(), None);
        consume(&p, 1_250_000);
        assert_eq!(p.owed(), 1_250_000);

        // A prepayment of 26.8M units goes out and is refused.
        p.cheques
            .put_out_for_test(26_800_000, async { Err::<(), _>("reset") });
        assert_eq!(p.owed(), 0, "the cheque that is out pays it");
        p.wait_verdict(Duration::from_secs(5)).await;
        assert_eq!(p.prepaid, 0);
        assert!(p.cheques.retry_pending());
        assert_eq!(p.owed(), 0, "its retry pays it, with money issued already");
        let shared = AtomicU64::new(0);
        p.publish(&shared, p.owed());
        assert_eq!(
            shared.load(Ordering::SeqCst),
            26_800_000 * 100,
            "the refused cheque, once"
        );

        // What goes beyond the refused cheque is owed.
        consume(&p, 26_000_000);
        assert_eq!(p.owed(), 27_250_000 - 26_800_000);
    }

    /// Once the paying has stopped no retry will come: what was
    /// consumed is owed, and is reported as unpaid.
    #[tokio::test]
    async fn after_the_paying_has_stopped_the_debt_is_owed_again() {
        let mut p = Pacer::start(threshold_feed(), peer(), None);
        consume(&p, 1_250_000);
        for _ in 0..3 {
            p.cheques
                .put_out_for_test(26_800_000, async { Err::<(), _>("reset") });
            p.wait_verdict(Duration::from_secs(5)).await;
        }
        assert!(p.cheques.gave_up());
        assert_eq!(p.owed(), 1_250_000);
        assert_eq!(p.unpaid(), 1_250_000);
    }

    /// A run whose cap is used up (a later `--repeat` iteration, an
    /// empty chequebook) dials nobody.
    #[test]
    fn a_cap_without_room_for_one_chunk_buys_nothing() {
        assert!(!cap_buys_a_chunk(0));
        // 92% of 20e9 PLUR is 184,000 units: less than one chunk.
        assert!(!cap_buys_a_chunk(20_000_000_000));
        // 92% of 25e9 PLUR is 230,000 units: one chunk.
        assert!(cap_buys_a_chunk(25_000_000_000));
        assert!(cap_buys_a_chunk(168_000_000_000));
    }

    /// A chunk list that names an address twice, and one that names
    /// what the store already holds.
    #[test]
    fn each_address_is_needed_once_and_not_if_it_is_stored() {
        let dir = std::env::temp_dir().join(format!("ds-needed-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let store = ChunkStore::open(&dir.join("chunks")).unwrap();
        let (a, b, c) = ([1u8; 32], [2u8; 32], [3u8; 32]);
        store.put(a, b"chunk-a").unwrap();
        assert_eq!(
            still_needed(vec![a, b, b, c, a, b], &store),
            (3, vec![b, c])
        );
        assert_eq!(still_needed(vec![a, a], &store), (1, Vec::new()));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn the_chequebooks_room_is_what_it_can_pay_less_what_it_promised() {
        let u = |n: u64| U256::from(n);
        assert_eq!(chequebook_room(u(500), u(354)), 146);
        assert_eq!(chequebook_room(u(500), u(500)), 0);
        assert_eq!(chequebook_room(u(500), u(900)), 0, "over-issued already");
        assert_eq!(chequebook_room(U256::MAX, u(0)), u64::MAX);
    }

    /// A refused cheque is not credit: the debt stays, the gate stays
    /// shut, and the connection is not one to reuse.
    #[tokio::test]
    async fn a_refused_cheque_is_not_credit() {
        let mut p = Pacer::start(threshold_feed(), peer(), None);
        let limit = DEFAULT_THRESHOLD * 105 / 100;
        consume(&p, limit);
        p.cheques
            .put_out_for_test(5_000_000, async { Err::<(), _>("reset") });
        p.wait_verdict(Duration::from_secs(5)).await;
        assert_eq!(p.prepaid, 0);
        assert_eq!(p.settled_units, 0);
        assert_eq!(p.unpaid(), limit);
        assert!(!p.admit(1));
        assert!(!p.cheques.clean());
        assert!(!p.cheque_unanswered);
    }

    #[test]
    fn the_pool_prices_the_work_in_sight_for_one_storer() {
        // A storer whose address starts with 0x10: bucket of three
        // chunks at proximity 12, 8 and 16 to it.
        let storer = [0x10u8; 32];
        let near = {
            let mut a = [0x10u8; 32];
            a[1] = 0x18; // differs at bit 12
            a
        };
        let far = {
            let mut a = [0x10u8; 32];
            a[1] = 0x90; // differs at bit 8
            a
        };
        let nearest = {
            let mut a = [0x10u8; 32];
            a[2] = 0x90; // differs at bit 16
            a
        };
        let price = |addr: &[u8; 32]| Accounting::peer_price(&storer, addr);
        assert_eq!(price(&near), 200_000);
        assert_eq!(price(&far), 240_000);
        assert_eq!(price(&nearest), 160_000);
        let pool = WorkPool::new(HashMap::from([(7u64, vec![near, far, nearest])]));
        // All of it, and no more than there is.
        assert_eq!(pool.price_ahead(7, 250, &storer), 600_000);
        assert_eq!(pool.price_ahead(7, 3, &storer), 600_000);
        // The next chunks are the ones `pop` hands out first.
        assert_eq!(pool.price_ahead(7, 1, &storer), 160_000);
        assert_eq!(pool.price_ahead(7, 2, &storer), 400_000);
        assert_eq!(pool.pop(7), Some(nearest));
        assert_eq!(pool.price_ahead(7, 250, &storer), 440_000);
        // Nothing in sight: nothing to prepay.
        assert_eq!(pool.price_ahead(7, 0, &storer), 0);
        assert_eq!(pool.price_ahead(8, 250, &storer), 0);
        // Another storer pays its own price for the same chunks.
        let other = [0x18u8; 32];
        assert_ne!(
            pool.price_ahead(7, 250, &other),
            pool.price_ahead(7, 250, &storer)
        );
    }

    #[test]
    fn opening_prepay_is_what_the_work_in_sight_costs() {
        let price = DEFAULT_CHUNK_PRICE;
        // Nothing to do, nothing to pay.
        assert_eq!(opening_prepay_units(0, 0, price), 0);
        // A connection that holds no credit pays for the work in sight
        // to the unit: here two chunks, at 210,000 and 220,000.
        assert_eq!(opening_prepay_units(430_000, 0, price), 430_000);
        // The slice is cut where the work is priced (`price_ahead`).
        assert_eq!(opening_prepay_units(u64::MAX, 0, u64::MAX), u64::MAX);
    }

    #[test]
    fn opening_prepay_counts_what_a_warm_connection_holds() {
        let price = DEFAULT_CHUNK_PRICE;
        // Enough already: no cheque.
        assert_eq!(opening_prepay_units(40 * price, 40 * price, price), 0);
        assert_eq!(opening_prepay_units(40 * price, 90 * price, price), 0);
        // Short by ten chunks or less: left to the drive loop and the
        // final sweep rather than a dust cheque.
        assert_eq!(opening_prepay_units(40 * price, 30 * price, price), 0);
        assert_eq!(opening_prepay_units(40 * price, 39 * price, price), 0);
        // Short by more: pay the difference only.
        assert_eq!(
            opening_prepay_units(40 * price, 29 * price, price),
            11 * price
        );
        assert_eq!(
            opening_prepay_units(250 * price, 30 * price, price),
            220 * price
        );
    }

    #[test]
    fn a_top_up_is_no_dust_cheque_unless_a_chunk_is_held_back() {
        let price = DEFAULT_CHUNK_PRICE;
        // Covered: nothing to send, held back or not.
        assert_eq!(top_up_units(40 * price, 40 * price, price, false), 0);
        assert_eq!(top_up_units(40 * price, 50 * price, price, true), 0);
        // Short by ten chunks or less: left to the final sweep.
        assert_eq!(top_up_units(40 * price, 30 * price, price, false), 0);
        assert_eq!(top_up_units(8 * price, 0, price, false), 0);
        // The same shortfall with a chunk held back by the gate: the
        // sweep is out of reach, so the credit has to come now. (A
        // bucket of eight whose opening prepay was refused.)
        assert_eq!(top_up_units(8 * price, 0, price, true), 8 * price);
        assert_eq!(
            top_up_units(40 * price, 30 * price, price, true),
            10 * price
        );
        // Short by more: the difference.
        assert_eq!(
            top_up_units(40 * price, 29 * price, price, false),
            11 * price
        );
    }

    #[test]
    fn a_shared_bucket_is_prepaid_by_shares() {
        let chunk = |i: u8| {
            let mut a = [0u8; 32];
            a[31] = i;
            a
        };
        let pool = Arc::new(WorkPool::new(HashMap::from([
            (7u64, (0..5).map(chunk).collect::<Vec<_>>()),
            (8u64, (0u8..=255).chain(0u8..44).map(chunk).collect()),
        ])));
        // Nobody at work yet, or one connection alone: all that remains.
        assert_eq!(pool.share_chunks(7), 5);
        let first = WorkPool::join(&pool, 7);
        assert_eq!(pool.share_chunks(7), 5);
        assert_eq!(prepay_horizon(&pool, 7), 5);
        // A second joins: half each, rounded up. Another bucket is not
        // touched by it.
        let second = WorkPool::join(&pool, 7);
        assert_eq!(pool.share_chunks(7), 3);
        assert_eq!(pool.share_chunks(8), 300);
        // The share follows the pile as it drains.
        assert!(pool.pop(7).is_some());
        assert_eq!(pool.share_chunks(7), 2);
        // One leaves: the other has the rest to itself again.
        drop(second);
        assert_eq!(pool.share_chunks(7), 4);
        drop(first);
        assert_eq!(pool.share_chunks(7), 4);
        // A slice is the most that is prepaid ahead, shared or not.
        assert_eq!(prepay_horizon(&pool, 8), PREPAY_SLICE_CHUNKS);
        let _a = WorkPool::join(&pool, 8);
        let _b = WorkPool::join(&pool, 8);
        assert_eq!(prepay_horizon(&pool, 8), 150);
        // An empty or unknown bucket: nothing ahead.
        assert_eq!(pool.share_chunks(9), 0);
        assert_eq!(prepay_horizon(&pool, 9), 0);
    }

    #[test]
    fn the_spend_cap_keeps_room_for_what_is_still_owed() {
        let rate = 100_000;
        let cap = 1_000_000_000_000; // 0.0001 xBZZ = 10,000,000 units
                                     // Nothing issued, nothing owed: 92% of the cap is usable.
        assert_eq!(room_under_cap(rate, 0, cap), 9_200_000);
        // What the run is committed to (issued, or still to pay) comes
        // off it.
        assert_eq!(room_under_cap(rate, 600_000_000_000, cap), 3_200_000);
        // At the usable share, and beyond it: no room.
        assert_eq!(room_under_cap(rate, 920_000_000_000, cap), 0);
        assert_eq!(room_under_cap(rate, 2 * cap, cap), 0);
        // A zero rate must not divide by zero.
        assert_eq!(room_under_cap(0, 0, cap), 920_000_000_000);
    }

    #[test]
    fn issued_and_owed_together_must_fit_the_usable_share() {
        let cap = 1_000_000_000_000;
        assert!(fits_under_cap(0, cap));
        assert!(fits_under_cap(920_000_000_000, cap));
        assert!(!fits_under_cap(920_000_000_001, cap));
        assert!(!fits_under_cap(cap, cap));
        // A cap of zero has room for nothing.
        assert!(fits_under_cap(0, 0));
        assert!(!fits_under_cap(1, 0));
    }

    #[test]
    fn what_a_connection_owes_is_net_of_credit_and_of_the_cheque_out() {
        let price = DEFAULT_CHUNK_PRICE;
        // Three chunks consumed, one in flight, credit for one.
        let mut p = Pacer::start(threshold_feed(), peer(), Some(price));
        for _ in 0..4 {
            assert!(p.admit(price));
        }
        for _ in 0..3 {
            p.mirror.apply(price);
        }
        assert_eq!(p.mirror.snapshot(), (3 * price, price));
        assert_eq!(p.owed(), 3 * price);
        assert_eq!(p.unpaid(), 2 * price, "in flight is not consumed yet");
    }

    #[test]
    fn a_prepayment_is_cut_to_the_room_or_left_out() {
        let price = DEFAULT_CHUNK_PRICE;
        // Room for all of it.
        assert_eq!(prepay_within(50 * price, 50 * price, price), 50 * price);
        assert_eq!(prepay_within(50 * price, u64::MAX, price), 50 * price);
        // Short, but what fits is worth a cheque: that much.
        assert_eq!(prepay_within(50 * price, 20 * price, price), 20 * price);
        assert_eq!(prepay_within(50 * price, 10 * price, price), 10 * price);
        // Short, and what fits is dust: nothing.
        assert_eq!(prepay_within(50 * price, 10 * price - 1, price), 0);
        assert_eq!(prepay_within(2 * price, price, price), 0);
        assert_eq!(prepay_within(50 * price, 0, price), 0);
        // A small bucket that fits is paid in full, however small.
        assert_eq!(prepay_within(2 * price, 2 * price, price), 2 * price);
    }

    #[test]
    fn a_connection_reports_what_it_still_owes_to_the_run() {
        let shared = AtomicU64::new(0);
        let mut a = Pacer::start(threshold_feed(), peer(), None);
        let mut b = Pacer::start(threshold_feed(), peer(), None);
        a.publish(&shared, 300_000);
        b.publish(&shared, 100_000);
        assert_eq!(
            shared.load(Ordering::Relaxed),
            400_000 * DEFAULT_RATE,
            "the sum over the connections, in PLUR"
        );
        // It replaces its own last figure, up or down.
        a.publish(&shared, 50_000);
        assert_eq!(shared.load(Ordering::Relaxed), 150_000 * DEFAULT_RATE);
        // A connection that issued nothing and ends takes its part out.
        a.publish(&shared, 0);
        b.publish(&shared, 0);
        assert_eq!(shared.load(Ordering::Relaxed), 0);
    }

    /// The moment a debt becomes a cheque must not show as more money
    /// (which would stop the run early) or as less (which would let
    /// another connection take room that is gone).
    #[tokio::test]
    async fn paying_a_debt_leaves_the_runs_commitment_as_it_was() {
        let shared = AtomicU64::new(0);
        let price = DEFAULT_CHUNK_PRICE;
        let mut p = Pacer::start(threshold_feed(), peer(), None);
        // The test cheque below is issued at 100 PLUR a unit.
        p.rate = 100;
        for _ in 0..3 {
            assert!(p.admit(price));
            p.mirror.apply(price);
        }
        p.publish(&shared, p.owed());
        let owing = shared.load(Ordering::Relaxed);
        assert_eq!(owing, 3 * price * 100);

        // The cheque for it goes out: issued now, and no longer owed.
        p.cheques
            .put_out_for_test(3 * price, std::future::pending::<Result<(), String>>());
        assert_eq!(p.owed(), 0);
        assert_eq!(p.issued_plur(), 3 * price * 100);
        p.publish(&shared, p.owed());
        assert_eq!(shared.load(Ordering::Relaxed), owing);

        // The connection ends: what it issued stays spent.
        p.publish(&shared, 0);
        assert_eq!(shared.load(Ordering::Relaxed), owing);
    }

    #[test]
    fn near_the_spend_cap_only_accepted_credit_buys_a_fetch() {
        let price = DEFAULT_CHUNK_PRICE;
        // No credit: the threshold's credit line is not used any more.
        let mut broke = Pacer::start(threshold_feed(), peer(), None);
        broke.budget_stop = true;
        assert!(!broke.admit(price));
        // Credit for two chunks is used up, and no third chunk follows.
        let mut paid = Pacer::start(threshold_feed(), peer(), Some(2 * price));
        paid.budget_stop = true;
        assert!(paid.admit(price));
        assert!(paid.admit(price));
        assert!(!paid.admit(price));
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
