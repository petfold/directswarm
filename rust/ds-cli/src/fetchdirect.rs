//! `directswarm fetch-direct` — M4: fetch a payload's chunks across N
//! settled storer connections (topology cache + bee fallback) into the
//! local store, and report aggregate throughput for the
//! connection-scaling measurement. `--verify` is a separate, offline
//! invocation: it reassembles the payload from the store and fetches
//! nothing.

use clap::Args;
use ds_core::{NodeRecord, SwarmAddress, TopologyCache};
use std::path::PathBuf;

#[derive(Args)]
#[allow(clippy::struct_excessive_bools)] // clap flags, not state
pub struct FetchDirectArgs {
    /// 64-hex bytes root of the payload (for reassembly/verify).
    #[arg(long)]
    pub reference: Option<String>,
    /// Chunk inventory CSV (`address_hex` column).
    #[arg(long, default_value = "../.phase0/chunks.csv")]
    pub chunks_csv: PathBuf,
    /// Merged topology cache CSV from M3.
    #[arg(long, default_value = "../.phase1/topology.csv")]
    pub topology_csv: PathBuf,
    /// Cap on chunks to fetch this run (spend/time budget; 0 = all).
    #[arg(long, default_value_t = 0)]
    pub max_chunks: usize,
    /// Number of concurrent storer connections.
    #[arg(long, default_value_t = 20)]
    pub connections: usize,
    /// Per-connection pipeline depth (measured: a storer saturates one
    /// client connection at ~8 in flight; deeper only queues there).
    #[arg(long, default_value_t = 8)]
    pub depth: usize,
    /// Neighborhood depth for storer↔chunk matching.
    #[arg(long, default_value_t = 9)]
    pub nbhd_depth: u8,
    /// Cheque spend cap in PLUR for this command, all `--repeat`
    /// iterations together (safety budget). The run works under less if
    /// the chequebook has less room. The default, 1e10 PLUR = 0.000001
    /// xBZZ, is less than one chunk costs: with it no storer is dialed
    /// and everything comes from the fallback. Give the run its budget.
    #[arg(long, default_value_t = 10_000_000_000)]
    pub max_issue_plur: u64,
    /// On-disk chunk store base path.
    #[arg(long, default_value = "../.phase1/m4-store")]
    pub store_base: PathBuf,
    /// Persisted per-peer settlement state (threshold, cheque-validation
    /// time, volume).
    #[arg(long, default_value = "../.phase1/peerstate.csv")]
    pub peerstate: PathBuf,
    /// Storers per bucket: 2+ hedges slow-storer tails by
    /// work-stealing within the shared bucket.
    #[arg(long, default_value_t = 1)]
    pub redundancy: usize,
    /// Wind down gracefully (sweep + exit, leftovers to fallback) when
    /// the direct plane trickles below 40 chunks/20 s.
    #[arg(long, default_value_t = false)]
    pub stall_exit: bool,
    /// Prepay-first settlement (one up-front cheque per storer + slice
    /// top-ups, converging to the exact consumed amount). What a
    /// connection has prepaid and not consumed when it closes is
    /// forfeited; the report says how much.
    #[arg(long, default_value_t = false)]
    pub prepay: bool,
    /// Fetch the payload this many times over PERSISTENT connections
    /// (daemon-warm benchmark: iteration 2+ skips all connection
    /// setup). The local store is cleared between iterations.
    #[arg(long, default_value_t = 1)]
    pub repeat: u32,
    /// Measurement mode: drop chunks no connection covers instead of
    /// using the bee fallback, so reported throughput is the direct
    /// plane's alone.
    #[arg(long, default_value_t = false)]
    pub direct_only: bool,
    /// Verify only: reassemble the payload from the local store into
    /// --output and stop. Nothing is fetched, nothing is dialed, no key
    /// is loaded; an incomplete store is an error. Needs --reference.
    #[arg(long, default_value_t = false)]
    pub verify: bool,
    /// Output file for --verify.
    #[arg(long)]
    pub output: Option<PathBuf>,
    #[arg(long, default_value = "http://localhost:1633")]
    pub bee_url: String,
    #[command(flatten)]
    pub identity: crate::ident::IdentityArgs,
    #[command(flatten)]
    pub settle: crate::ident::SettleArgs,
    #[arg(long, default_value = "https://rpc.gnosischain.com")]
    pub rpc_url: String,
    #[arg(long, default_value_t = 1)]
    pub network_id: u64,
    #[arg(long, default_value_t = 100)]
    pub chain_id: u64,
    /// Append a result row here.
    #[arg(long, default_value = "../.phase1/m5-scaling.csv")]
    pub csv_out: PathBuf,
}

fn parse_hex<const N: usize>(label: &str, s: &str) -> Result<[u8; N], String> {
    let s = s.trim().trim_start_matches("0x").trim_start_matches("0X");
    let mut out = [0u8; N];
    hex::decode_to_slice(s, &mut out).map_err(|e| format!("{label}: {e}"))?;
    Ok(out)
}

fn load_chunks(path: &std::path::Path, max: usize) -> Result<Vec<SwarmAddress>, String> {
    let text =
        std::fs::read_to_string(path).map_err(|e| format!("read {}: {e}", path.display()))?;
    let mut lines = text.lines();
    let header = lines.next().ok_or("chunks csv empty")?;
    let col = header
        .split(',')
        .position(|c| c.trim() == "address_hex")
        .ok_or("no address_hex column")?;
    let mut out = Vec::new();
    for line in lines {
        if let Some(cell) = line.split(',').nth(col) {
            if let Ok(a) = parse_hex::<32>("chunk", cell) {
                out.push(a);
                if max > 0 && out.len() >= max {
                    break;
                }
            }
        }
    }
    Ok(out)
}

fn load_topology(path: &std::path::Path, reference: SwarmAddress) -> Result<TopologyCache, String> {
    let text =
        std::fs::read_to_string(path).map_err(|e| format!("read {}: {e}", path.display()))?;
    let mut cache = TopologyCache::new(reference);
    let mut lines = text.lines();
    let _ = lines.next(); // header
    for line in lines {
        let cols: Vec<&str> = line.split(',').collect();
        let (Some(oh), Some(dialed), Some(rtt), Some(seen), Some(under)) = (
            cols.first(),
            cols.get(1),
            cols.get(2),
            cols.get(3),
            cols.get(4),
        ) else {
            continue;
        };
        let Ok(overlay) = parse_hex::<32>("overlay", oh) else {
            continue;
        };
        cache.upsert(NodeRecord {
            overlay,
            underlays: under.split('|').map(ToString::to_string).collect(),
            rtt_ms: rtt.parse().ok(),
            last_seen_tick: seen.parse().unwrap_or(0),
            dialed_ok: *dialed == "1",
        });
    }
    Ok(cache)
}

#[allow(clippy::too_many_lines, clippy::cast_precision_loss)]
pub async fn run(args: FetchDirectArgs) -> i32 {
    if args.verify {
        // Store-only by contract. Fetching what a store lacks is a
        // decision with a spend attached, so it is never a side effect
        // of asking whether the store is complete.
        return verify(&args).await;
    }
    let chunks = match load_chunks(&args.chunks_csv, args.max_chunks) {
        Ok(c) if !c.is_empty() => c,
        Ok(_) => {
            eprintln!("error: no chunks loaded");
            return 2;
        }
        Err(e) => {
            eprintln!("error: {e}");
            return 2;
        }
    };
    let (chequebook, ledger_path) = match args
        .settle
        .chequebook(&args.identity)
        .and_then(|c| Ok((c, args.settle.ledger_path(&args.identity)?)))
    {
        Ok(v) => v,
        Err(e) => {
            eprintln!("error: {e}");
            return 2;
        }
    };
    // The topology reference overlay is our own; recompute after identity.
    let identity = match args.identity.load(args.network_id) {
        Ok(id) => id,
        Err(e) => {
            eprintln!("error: identity: {e}");
            return 1;
        }
    };
    let cache = match load_topology(&args.topology_csv, identity.overlay) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("error: topology: {e}");
            return 2;
        }
    };
    eprintln!(
        "fetch-direct: {} chunks, {} connections, depth {}, cache {} storers, spend cap {} PLUR",
        chunks.len(),
        args.connections,
        args.depth,
        cache.len(),
        args.max_issue_plur
    );

    let stop = stop_on_interrupt();
    let mut opts = ds_net::schedule::ScheduleOptions {
        network_id: args.network_id,
        chain_id: args.chain_id,
        chequebook,
        rpc_url: args.rpc_url.clone(),
        ledger_path,
        bee_url: args.bee_url.clone(),
        store_base: args.store_base.clone(),
        peerstate_path: args.peerstate.clone(),
        connections: args.connections,
        start_depth: args.depth,
        max_depth: args.depth,
        depth: args.nbhd_depth,
        max_issue_plur: args.max_issue_plur,
        redundancy: args.redundancy,
        direct_only: args.direct_only,
        stall_exit: args.stall_exit,
        prepay: args.prepay,
        stop: Some(stop.clone()),
    };

    let warm_pool = std::sync::Arc::new(ds_net::schedule::ConnPool::default());
    let mut report = None;
    // Prepaid, unconsumed units on connections that closed, summed over
    // every iteration (the report below is the last iteration's).
    let mut forfeited_closed = 0u64;
    // What the earlier iterations issued comes off the cap: it is one
    // cap for the command. (Until 2026-12-11 every iteration had the
    // whole of it.)
    let mut issued_before = 0u64;
    let iterations = args.repeat.max(1);
    // The iteration that a stop kept from starting.
    let mut stopped_before = None;
    for iter in 1..=iterations {
        opts.max_issue_plur = args.max_issue_plur.saturating_sub(issued_before);
        if iter > 1 {
            if stop.load(std::sync::atomic::Ordering::Relaxed) {
                // A stop that found the iteration before with nothing
                // left to fetch. That one's store is whole: it stays.
                stopped_before = Some(iter);
                break;
            }
            // Cold local store per iteration; connections stay warm.
            ds_net::store::ChunkStore::remove_files(&args.store_base);
        }
        let started = std::time::Instant::now();
        match ds_net::schedule::fetch_scheduled(
            &identity,
            &cache,
            chunks.clone(),
            &opts,
            Some(warm_pool.clone()),
        )
        .await
        {
            Ok(r) => {
                eprintln!(
                    "iteration {iter}: {} direct in {:.1}s = {:.3} MB/s ({} warm conns parked); cheques: {} accepted, {} refused, {} unanswered",
                    r.chunks_from_direct,
                    started.elapsed().as_secs_f64(),
                    r.direct_mbps(),
                    warm_pool.lock().map_or(0, |g| g.len()),
                    r.cheques_accepted,
                    r.cheques_refused,
                    r.cheques_unanswered
                );
                forfeited_closed += r.surplus_forfeited_units;
                issued_before =
                    issued_before.saturating_add(u64::try_from(r.cheque_plur).unwrap_or(u64::MAX));
                let interrupted = r.interrupted;
                report = Some(r);
                if interrupted {
                    break;
                }
            }
            Err(e) => {
                eprintln!("error: schedule (iteration {iter}): {e:#}");
                return 1;
            }
        }
    }
    let report = report.expect("at least one iteration");

    let direct_mbps = report.direct_mbps();
    let per_conn = if report.connections_opened > 0 {
        direct_mbps / report.connections_opened as f64
    } else {
        0.0
    };
    println!("== M4 fetch-direct report ==");
    println!("connections:     {} opened", report.connections_opened);
    println!(
        "chunks:          {} direct + {} fallback + {} dropped-uncovered + {} {} / {} total",
        report.chunks_from_direct,
        report.chunks_from_fallback,
        report.chunks_dropped_uncovered,
        report.chunks_failed,
        if report.interrupted {
            "not fetched (interrupted)"
        } else {
            "failed"
        },
        report.chunks_total
    );
    println!(
        "DIRECT plane:    {} bytes in {:.1}s = {:.3} MB/s aggregate ({:.4} MB/s per connection)",
        report.direct_bytes,
        report.wall.as_secs_f64(),
        direct_mbps,
        per_conn
    );
    println!(
        "fallback plane:  {} bytes = {:.3} MB/s (bee forwarding)",
        report.fallback_bytes,
        report.total_mbps() - direct_mbps
    );
    println!(
        "settlement:      {} cheques = {} PLUR; {} refresh units; residual {} units",
        report.cheques_issued, report.cheque_plur, report.refresh_units, report.residual_debt_units
    );
    let mut accept_ms = report.cheque_accept_ms.clone();
    accept_ms.sort_unstable();
    println!(
        "cheque verdicts: {} accepted, {} refused, {} unanswered; accept time p50 {} ms, p95 {} ms, max {} ms",
        report.cheques_accepted,
        report.cheques_refused,
        report.cheques_unanswered,
        crate::probe::median(&accept_ms),
        crate::probe::percentile95(&accept_ms),
        accept_ms.last().copied().unwrap_or(0)
    );
    println!(
        "peer learning:   {} storers' cheque-validation time newly on file; {}/{} connections zero-debt CONFIRMED by peer",
        report.lambdas_measured, report.zero_confirmed_conns, report.connections_opened
    );
    let setup = report.setup_failures;
    println!(
        "setup failures:  {} dial + {} handshake + {} overlay mismatch (storers tried, not used)",
        setup.dial, setup.handshake, setup.overlay_mismatch
    );
    if report.spend_cap_reached {
        // A cap without room for one chunk: the run dialed nobody.
        let no_room = !ds_net::schedule::cap_buys_a_chunk(report.spend_cap_plur);
        let rest = match (no_room, args.direct_only) {
            (false, true) => "the rest was not fetched (--direct-only)",
            (false, false) => "the rest went to the fallback",
            (true, true) => "nothing was fetched (--direct-only)",
            (true, false) => "everything went to the fallback",
        };
        let whose = if report.spend_cap_plur < opts.max_issue_plur {
            " PLUR, the room the chequebook had left".to_string()
        } else if opts.max_issue_plur < args.max_issue_plur {
            format!(
                " PLUR, what the earlier iterations left of {}",
                args.max_issue_plur
            )
        } else {
            " PLUR".to_string()
        };
        if no_room {
            println!(
                "spend cap:       NO ROOM ({}{whose}): that is less than one chunk costs, so no storer was dialed; {rest}",
                report.spend_cap_plur
            );
        } else {
            println!(
                "spend cap:       REACHED ({}{whose}): from then on no storer was dialed and no new credit was used; {rest}",
                report.spend_cap_plur
            );
        }
    }
    // The warm connections close when this process exits, and bee
    // zeroes our surplus at the next connect: what they still hold is
    // forfeited too.
    let forfeited_at_exit = ds_net::schedule::parked_surplus_units(&warm_pool);
    let forfeited = forfeited_closed + forfeited_at_exit;
    if forfeited > 0 {
        println!(
            "prepaid, unused: {forfeited} units (~{:.5} xBZZ) FORFEITED: {forfeited_closed} on connections closed during the run + {forfeited_at_exit} on warm connections closed at exit",
            forfeited as f64 * 1e5 / 1e16
        );
    }
    if !report.errors.is_empty() {
        eprintln!(
            "errors ({} shown of {}):",
            report.errors.len().min(5),
            report.errors.len()
        );
        for e in report.errors.iter().take(5) {
            eprintln!("  {e}");
        }
    }

    if report.interrupted {
        // Not a measurement: no CSV row. 130 is what a shell reports
        // for a program ended by Ctrl-C.
        println!(
            "INTERRUPTED:     {} chunks not fetched; what was consumed is paid (see residual above). No CSV row is written for an interrupted run. Run again with the same --store-base to go on from here",
            report.chunks_failed
        );
        return 130;
    }
    if let Some(iter) = stopped_before {
        // Not the measurement that was asked for: no CSV row either.
        println!(
            "INTERRUPTED:     before iteration {iter} of {iterations}, which was not started. The report above is the last finished iteration's: its store is kept, and what it consumed is paid (see residual above). No CSV row is written for an interrupted run"
        );
        return 130;
    }
    if let Err(e) = append_csv(&args, &report, direct_mbps, per_conn, &accept_ms) {
        eprintln!("warning: csv append failed: {e}");
    }

    i32::from(report.chunks_from_direct == 0)
}

/// A flag that goes up at the first Ctrl-C (or SIGTERM), for
/// [`ds_net::schedule::ScheduleOptions::stop`]: the run then ends in
/// order instead of being killed with debts open and its progress
/// unwritten. A second one ends the process at once.
fn stop_on_interrupt() -> std::sync::Arc<std::sync::atomic::AtomicBool> {
    use std::sync::atomic::Ordering;
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let flag = stop.clone();
    tokio::spawn(async move {
        loop {
            wait_for_interrupt().await;
            if flag.swap(true, Ordering::Relaxed) {
                eprintln!("interrupted again: ending at once");
                std::process::exit(130);
            }
            eprintln!(
                "interrupted: stopping in order (paid credit is used up, what is owed is paid, connections close). Interrupt again to end at once, without settling"
            );
        }
    });
    stop
}

#[cfg(unix)]
async fn wait_for_interrupt() {
    use tokio::signal::unix::{signal, SignalKind};
    match (
        signal(SignalKind::interrupt()),
        signal(SignalKind::terminate()),
    ) {
        (Ok(mut int), Ok(mut term)) => {
            tokio::select! {
                _ = int.recv() => {}
                _ = term.recv() => {}
            }
        }
        // No handler could be installed: never report an interrupt.
        _ => std::future::pending().await,
    }
}

#[cfg(not(unix))]
async fn wait_for_interrupt() {
    if tokio::signal::ctrl_c().await.is_err() {
        std::future::pending::<()>().await;
    }
}

async fn verify(args: &FetchDirectArgs) -> i32 {
    let Some(reference) = &args.reference else {
        eprintln!("--verify needs --reference");
        return 2;
    };
    let root = match parse_hex::<32>("reference", reference) {
        Ok(r) => r,
        Err(e) => {
            eprintln!("error: {e}");
            return 2;
        }
    };
    let store = match ds_net::store::ChunkStore::open(&args.store_base) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("error: store: {e}");
            return 1;
        }
    };
    let out_path = args
        .output
        .clone()
        .unwrap_or_else(|| PathBuf::from(format!("{}.bin", &reference[..16])));
    let fetcher = ds_net::store::StoreFetcher(&store);
    eprintln!(
        "reassembling from store ({} chunks) -> {}",
        store.len(),
        out_path.display()
    );
    match ds_net::fetch_to_file(&fetcher, root, &out_path, &|_, _| {}).await {
        Ok(outcome) => {
            eprintln!(
                "reassembled {} bytes -> {} (sha256 it against the reference)",
                outcome.total_span,
                out_path.display()
            );
            0
        }
        Err(e) => {
            eprintln!("error: reassembly failed (store likely incomplete): {e}");
            1
        }
    }
}

#[allow(clippy::cast_precision_loss)]
fn append_csv(
    args: &FetchDirectArgs,
    report: &ds_net::schedule::ScheduleReport,
    mbps: f64,
    per_conn: f64,
    sorted_accept_ms: &[u64],
) -> Result<(), String> {
    use std::io::Write;
    let mut f = crate::csvout::open_for_append(
        &args.csv_out,
        "connections,depth,chunks_direct,chunks_fallback,chunks_dropped,direct_bytes,wall_secs,direct_mb_per_s,mb_per_s_per_conn,cheques,cheque_plur,refresh_units,residual_units,cheques_accepted,cheques_refused,cheques_unanswered,accept_ms_p50,accept_ms_p95,zero_confirmed_conns,spend_cap_reached",
    )?;
    writeln!(
        f,
        "{},{},{},{},{},{},{:.2},{mbps:.4},{per_conn:.4},{},{},{},{},{},{},{},{},{},{},{}",
        report.connections_opened,
        args.depth,
        report.chunks_from_direct,
        report.chunks_from_fallback,
        report.chunks_dropped_uncovered,
        report.direct_bytes,
        report.wall.as_secs_f64(),
        report.cheques_issued,
        report.cheque_plur,
        report.refresh_units,
        report.residual_debt_units,
        report.cheques_accepted,
        report.cheques_refused,
        report.cheques_unanswered,
        crate::probe::median(sorted_accept_ms),
        crate::probe::percentile95(sorted_accept_ms),
        report.zero_confirmed_conns,
        u8::from(report.spend_cap_reached),
    )
    .map_err(|e| e.to_string())
}
