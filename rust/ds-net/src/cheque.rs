//! What a storer made of a cheque, and what one connection does about
//! it.
//!
//! Bee's swap handler ends the cheque stream cleanly only after it has
//! checked the cheque, stored it and credited the payer; on any failure
//! it resets the stream (bee `swapprotocol.handler` and
//! `swap.ReceiveCheque`). Upstream ant's `swap::await_processed` reads
//! that ending. Until 2026-12 this client closed its half straight
//! after the write and took the cheque for credited once a guessed
//! validation time (λ) had passed. It now reads the ending of every
//! cheque stream:
//!
//! - [`Verdict::Accepted`]: the storer holds the cheque and has
//!   credited it. Only from here on do its units count as paid.
//! - [`Verdict::Refused`]: the storer reset the stream, or the stream
//!   was lost before it answered. Nothing counts as paid.
//! - [`Verdict::Unanswered`]: no ending within [`VERDICT_TIMEOUT`].
//!   Nothing counts as paid, and the connection stops paying: a second
//!   cheque sent while the first may still be accepted could not be
//!   told apart from it.
//!
//! ## One cheque at a time, and what a retry carries
//!
//! A connection has at most one cheque out ([`ChequeTrack`]): the next
//! is written only once the verdict on the last is in. That is what
//! makes the sums below exact.
//!
//! A cheque normally stacks on the ledger's issued cumulative: the
//! storer is taken to hold every cheque issued to it so far. A cheque
//! sent after one that was not accepted is built instead on what that
//! one was built on, and never below the issued cumulative
//! ([`cheque_sums`]). So a retry for the same amount is the same cheque
//! again, and a retry for more adds only the difference. Stacking a
//! second payment on a refused first would let a storer collect twice
//! by refusing, since it may keep a cheque that it refused (upstream
//! ant issue #283).
//!
//! Either way the storer credits, within this connection, the retry's
//! cumulative less the base: if it did keep the refused cheque, it
//! credited that part when it took it. Bee refuses a cheque that does
//! not raise the cumulative it holds, so a retry of a cheque the storer
//! in fact kept is refused again, until the amount grows past it.
//!
//! After [`MAX_ATTEMPTS`] attempts in a row without an accept the
//! connection stops paying, and with that it stops fetching: a storer
//! that can't be paid is not used.
//!
//! ## Across connections
//!
//! The base lives and dies with the connection. A new connection again
//! takes the storer to hold everything issued. So a cheque left without
//! an accept when its connection closed is assumed held: the next
//! connection's first cheque stacks on it. If the storer did not hold
//! it, it credits that amount on top, which this client does not count:
//! at worst one cheque's amount of overpayment for each connection that
//! ended that way. The other choice (upstream ant's: remember the last
//! cumulative known to be accepted, on disk) is exact in that case but
//! strands a storer that did hold the cheque, whose every later cheque
//! for less is refused. Bee has no way to ask which cumulative it
//! holds.

use libp2p::PeerId;
use primitive_types::U256;
use std::fmt::Display;
use std::future::Future;
use std::time::{Duration, Instant};
use tokio::sync::oneshot;

use crate::direct::{emit_settlement_cheque, ChequeEmit, EmitError, RateEmitOutcome};

/// Longest wait for a storer's answer to a cheque. Bee answers after
/// its on-chain checks (issuer, balance, paid-out; the factory too on a
/// first cheque) against the storer's own RPC endpoint: 0.2 s at the
/// median on 2026-12-10, but 12–19 s on a fifth of the storers measured
/// in 2026-08. While it waits, the connection only fetches within the
/// payment threshold.
pub(crate) const VERDICT_TIMEOUT: Duration = Duration::from_secs(30);

/// Cheque attempts in a row that a connection lets end without an
/// accept before it stops paying.
pub(crate) const MAX_ATTEMPTS: u32 = 3;

/// Pause before the attempt that follows a failed one. A storer mostly
/// fails on its chain RPC, which needs a moment.
const RETRY_PAUSE: [Duration; 2] = [Duration::from_secs(1), Duration::from_secs(3)];

/// How a cheque stream ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Verdict {
    /// Bee closed the stream cleanly: it has stored the cheque and
    /// credited it.
    Accepted,
    /// The stream was reset or lost before a clean close.
    Refused(String),
    /// Nothing within [`VERDICT_TIMEOUT`].
    Unanswered,
}

/// A cheque's verdict, read in the background.
pub(crate) struct PendingVerdict {
    rx: oneshot::Receiver<(Verdict, Duration)>,
}

impl PendingVerdict {
    /// Run `ending` (the read of the stream's end) to its result, for at
    /// most [`VERDICT_TIMEOUT`]. The task owns the stream, so the
    /// stream is finished properly whether or not anybody asks for the
    /// verdict.
    pub(crate) fn watch<F, E>(ending: F) -> Self
    where
        F: Future<Output = Result<(), E>> + Send + 'static,
        E: Display,
    {
        Self::watch_for(ending, VERDICT_TIMEOUT)
    }

    fn watch_for<F, E>(ending: F, limit: Duration) -> Self
    where
        F: Future<Output = Result<(), E>> + Send + 'static,
        E: Display,
    {
        let (tx, rx) = oneshot::channel();
        let written = Instant::now();
        tokio::spawn(async move {
            let verdict = match tokio::time::timeout(limit, ending).await {
                Ok(Ok(())) => Verdict::Accepted,
                Ok(Err(why)) => Verdict::Refused(why.to_string()),
                Err(_) => Verdict::Unanswered,
            };
            let _ = tx.send((verdict, written.elapsed()));
        });
        Self { rx }
    }

    /// The verdict and how long it took, if it is in.
    fn try_take(&mut self) -> Option<(Verdict, Duration)> {
        match self.rx.try_recv() {
            Ok(answer) => Some(answer),
            Err(oneshot::error::TryRecvError::Empty) => None,
            Err(oneshot::error::TryRecvError::Closed) => Some(Self::lost()),
        }
    }

    /// Wait for the verdict.
    async fn wait(&mut self) -> (Verdict, Duration) {
        (&mut self.rx).await.unwrap_or_else(|_| Self::lost())
    }

    /// The watching task ended without an answer (the runtime is
    /// shutting down).
    fn lost() -> (Verdict, Duration) {
        (
            Verdict::Refused("the task reading the cheque stream ended".into()),
            Duration::ZERO,
        )
    }

    /// Log the verdict when it comes in, for a caller that does not act
    /// on it.
    pub(crate) fn report(mut self, peer: PeerId, units: u64, cumulative: U256) {
        tokio::spawn(async move {
            let (verdict, took) = self.wait().await;
            let answer_ms = millis(took);
            match verdict {
                Verdict::Accepted => {
                    tracing::info!(%peer, units, %cumulative, answer_ms, "cheque accepted");
                }
                Verdict::Refused(why) => {
                    tracing::warn!(%peer, units, %cumulative, answer_ms, "cheque NOT accepted: {why}");
                }
                Verdict::Unanswered => {
                    tracing::warn!(%peer, units, %cumulative, answer_ms, "cheque not answered");
                }
            }
        });
    }
}

fn millis(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

/// The figures of one cheque.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ChequeSums {
    /// The cumulative the cheque is signed for.
    pub cumulative: U256,
    /// The cumulative it is built on: what the storer is taken to hold.
    pub built_on: U256,
    /// PLUR it adds to what the chequebook has promised the storer:
    /// nothing for a cheque sent again.
    pub adds: U256,
    /// Accounting units the storer credits on this connection if it
    /// accepts.
    pub credit_units: u64,
}

/// The cheque that pays `units` at the storer's `rate` (PLUR per unit)
/// and one-time `deduction`.
///
/// `issued` is the ledger's cumulative for the storer. `base` is `None`
/// for a cheque that follows an accepted one, or the first of a
/// connection: it stacks on `issued`. After a cheque that was not
/// accepted it is what that cheque was built on, and the new cheque is
/// that base plus the amount, but never below `issued`. See the module
/// docs.
///
/// `None` if the figures don't make a cheque: a zero rate, an overflow,
/// or a base above the issued cumulative.
pub(crate) fn cheque_sums(
    issued: U256,
    base: Option<U256>,
    units: u64,
    rate: U256,
    deduction: U256,
) -> Option<ChequeSums> {
    if rate.is_zero() {
        return None;
    }
    let built_on = base.unwrap_or(issued);
    if built_on > issued {
        return None;
    }
    let amount = U256::from(units)
        .checked_mul(rate)?
        .checked_add(deduction)?;
    let cumulative = built_on.checked_add(amount)?.max(issued);
    // Bee credits `(received − deduction) / rate`, where `received` is
    // the cheque's cumulative less the one it held before.
    let credited = (cumulative - built_on).saturating_sub(deduction) / rate;
    Some(ChequeSums {
        cumulative,
        built_on,
        adds: cumulative - issued,
        credit_units: u64::try_from(credited).unwrap_or(u64::MAX),
    })
}

/// A cheque that is out, awaiting its verdict.
struct InFlight {
    credit_units: u64,
    built_on: U256,
    cumulative: U256,
    verdict: PendingVerdict,
}

/// What became of a connection's cheques. Every cheque that was issued
/// ends in exactly one of the three verdict counts.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct ChequeTally {
    /// Cheques issued (recorded in the ledger and written, or lost in
    /// the write).
    pub issued: u64,
    /// PLUR they added to what the chequebook has promised.
    pub issued_plur: u128,
    pub accepted: u64,
    /// Reset by the storer, or lost with the stream or the connection.
    pub refused: u64,
    /// No answer in [`VERDICT_TIMEOUT`], or none before the connection
    /// was given up.
    pub unanswered: u64,
    /// Time from the cheque's write to the storer's accept, in ms, for
    /// each accepted cheque.
    pub accept_ms: Vec<u64>,
}

/// A verdict that came in, and what it is worth.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Settled {
    pub verdict: Verdict,
    /// Units the storer credited: zero unless it accepted.
    pub credit_units: u64,
}

/// One connection's cheques: the one that is out, what a retry is built
/// on, and when to stop. See the module docs.
pub(crate) struct ChequeTrack {
    peer: PeerId,
    inflight: Option<InFlight>,
    /// Base of the last cheque, while that cheque is not accepted.
    retry_base: Option<U256>,
    /// Units that cheque was to credit. Its retry is the same cheque or
    /// a larger one, so it credits at least these, and for them it adds
    /// nothing to what is issued.
    retry_units: u64,
    failed_in_row: u32,
    gave_up: bool,
    not_before: Option<Instant>,
    pub(crate) tally: ChequeTally,
}

impl ChequeTrack {
    pub(crate) fn new(peer: PeerId) -> Self {
        Self {
            peer,
            inflight: None,
            retry_base: None,
            retry_units: 0,
            failed_in_row: 0,
            gave_up: false,
            not_before: None,
            tally: ChequeTally::default(),
        }
    }

    /// A cheque is out and its verdict is not in.
    pub(crate) fn busy(&self) -> bool {
        self.inflight.is_some()
    }

    /// Units the cheque that is out will add if it is accepted. Not
    /// credit yet, but not to be paid for a second time either.
    pub(crate) fn inflight_units(&self) -> u64 {
        self.inflight.as_ref().map_or(0, |f| f.credit_units)
    }

    /// A cheque was not accepted and its retry has not gone out yet.
    /// What it was to pay is still to be paid, by a cheque whose money
    /// is issued already.
    pub(crate) fn retry_pending(&self) -> bool {
        !self.busy() && !self.gave_up && self.retry_base.is_some()
    }

    /// Units the pending retry will credit without adding to what is
    /// issued: those of the cheque that was not accepted. Zero when no
    /// retry is pending.
    pub(crate) fn retry_units(&self) -> u64 {
        if self.retry_pending() {
            self.retry_units
        } else {
            0
        }
    }

    /// This connection has stopped paying its storer.
    pub(crate) fn gave_up(&self) -> bool {
        self.gave_up
    }

    /// A cheque may go out now.
    pub(crate) fn ready(&self) -> bool {
        !self.busy() && !self.gave_up && self.not_before.is_none_or(|at| Instant::now() >= at)
    }

    /// Nothing is out and nothing is left without an accept: the
    /// connection's credit is what its accepted cheques say.
    pub(crate) fn clean(&self) -> bool {
        !self.busy() && !self.gave_up && self.retry_base.is_none()
    }

    /// Send a cheque for `e.debt_units`. Call only when [`Self::ready`].
    /// The verdict comes in through [`Self::poll`] or [`Self::wait`].
    ///
    /// # Errors
    /// No cheque is out: none could be issued, or the write failed. A
    /// failure counts as an attempt.
    pub(crate) async fn send(&mut self, e: ChequeEmit<'_>) -> anyhow::Result<RateEmitOutcome> {
        if !self.ready() {
            // A second cheque on top of one that is out would make both
            // verdicts meaningless.
            anyhow::bail!("no cheque now: one is out, or this connection has stopped paying");
        }
        match emit_settlement_cheque(e, self.retry_base).await {
            Ok(sent) => {
                self.put_out(&sent.outcome, sent.verdict);
                Ok(sent.outcome)
            }
            Err(EmitError::NotIssued(why)) => {
                self.attempt_failed();
                Err(why)
            }
            Err(EmitError::Unsent { outcome, why }) => {
                // Issued, and the storer may hold what was written of it.
                let outcome = *outcome;
                self.count_issued(&outcome);
                self.tally.refused += 1;
                self.retry_base = Some(outcome.built_on);
                self.retry_units = outcome.credit_units;
                self.attempt_failed();
                Err(why)
            }
        }
    }

    fn count_issued(&mut self, outcome: &RateEmitOutcome) {
        self.tally.issued += 1;
        self.tally.issued_plur = self.tally.issued_plur.saturating_add(outcome.plur);
    }

    fn put_out(&mut self, outcome: &RateEmitOutcome, verdict: PendingVerdict) {
        self.count_issued(outcome);
        self.inflight = Some(InFlight {
            credit_units: outcome.credit_units,
            built_on: outcome.built_on,
            cumulative: outcome.cumulative,
            verdict,
        });
    }

    /// Put a cheque for `units` out whose stream ends as `ending` does:
    /// for tests of what a caller does with the verdict.
    #[cfg(test)]
    pub(crate) fn put_out_for_test<F, E>(&mut self, units: u64, ending: F)
    where
        F: Future<Output = Result<(), E>> + Send + 'static,
        E: Display,
    {
        let outcome = RateEmitOutcome {
            plur: u128::from(units) * 100,
            plur_u256: U256::from(units) * 100,
            rate: 100,
            cumulative: U256::from(units) * 100,
            built_on: U256::zero(),
            credit_units: units,
        };
        self.put_out(&outcome, PendingVerdict::watch(ending));
    }

    fn attempt_failed(&mut self) {
        self.failed_in_row += 1;
        if self.failed_in_row >= MAX_ATTEMPTS {
            self.gave_up = true;
            return;
        }
        let pause = usize::try_from(self.failed_in_row - 1)
            .ok()
            .and_then(|i| RETRY_PAUSE.get(i))
            .unwrap_or(&RETRY_PAUSE[RETRY_PAUSE.len() - 1]);
        self.not_before = Some(Instant::now() + *pause);
    }

    /// The verdict on the cheque that is out, if it is in.
    pub(crate) fn poll(&mut self) -> Option<Settled> {
        let answer = self.inflight.as_mut()?.verdict.try_take()?;
        let cheque = self.inflight.take()?;
        Some(self.settle(&cheque, answer))
    }

    /// Wait up to `limit` for the verdict on the cheque that is out.
    pub(crate) async fn wait(&mut self, limit: Duration) -> Option<Settled> {
        let pending = &mut self.inflight.as_mut()?.verdict;
        let answer = tokio::time::timeout(limit, pending.wait()).await.ok()?;
        let cheque = self.inflight.take()?;
        Some(self.settle(&cheque, answer))
    }

    /// The connection is being given up with a cheque still out: its
    /// verdict will not be read.
    pub(crate) fn abandon(&mut self) {
        if let Some(cheque) = self.inflight.take() {
            self.tally.unanswered += 1;
            self.retry_base = Some(cheque.built_on);
            self.gave_up = true;
            tracing::warn!(
                peer = %self.peer,
                units = cheque.credit_units,
                cumulative = %cheque.cumulative,
                "connection closed before the storer answered a cheque"
            );
        }
    }

    fn settle(&mut self, cheque: &InFlight, (verdict, took): (Verdict, Duration)) -> Settled {
        let answer_ms = millis(took);
        let credit_units = match &verdict {
            Verdict::Accepted => {
                self.retry_base = None;
                self.retry_units = 0;
                self.failed_in_row = 0;
                self.not_before = None;
                self.tally.accepted += 1;
                self.tally.accept_ms.push(answer_ms);
                tracing::debug!(
                    peer = %self.peer,
                    units = cheque.credit_units,
                    cumulative = %cheque.cumulative,
                    answer_ms,
                    "cheque accepted"
                );
                cheque.credit_units
            }
            Verdict::Refused(why) => {
                self.retry_base = Some(cheque.built_on);
                self.retry_units = cheque.credit_units;
                self.tally.refused += 1;
                self.attempt_failed();
                tracing::warn!(
                    peer = %self.peer,
                    units = cheque.credit_units,
                    cumulative = %cheque.cumulative,
                    answer_ms,
                    attempt = self.failed_in_row,
                    gave_up = self.gave_up,
                    "cheque NOT accepted: {why}"
                );
                0
            }
            Verdict::Unanswered => {
                self.retry_base = Some(cheque.built_on);
                self.tally.unanswered += 1;
                self.gave_up = true;
                tracing::warn!(
                    peer = %self.peer,
                    units = cheque.credit_units,
                    cumulative = %cheque.cumulative,
                    answer_ms,
                    "cheque not answered: paying this storer stops"
                );
                0
            }
        };
        Settled {
            verdict,
            credit_units,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn u(n: u64) -> U256 {
        U256::from(n)
    }

    /// Bee's side of [`cheque_sums`]: what it credits for `cumulative`
    /// when it held `held` (`chequestore.ReceiveCheque`, then
    /// `swap.ReceiveCheque`), or `None` where it refuses.
    fn bee_credits(held: U256, cumulative: U256, rate: U256, deduction: U256) -> Option<U256> {
        if cumulative <= held {
            return None; // ErrChequeNotIncreasing
        }
        let amount = cumulative - held;
        if amount < deduction || amount - deduction < rate {
            return None; // ErrChequeValueTooLow
        }
        Some((amount - deduction) / rate)
    }

    #[test]
    fn a_cheque_stacks_on_the_issued_cumulative() {
        let s = cheque_sums(u(1_000), None, 5, u(100), u(0)).unwrap();
        assert_eq!(s.cumulative, u(1_500));
        assert_eq!(s.built_on, u(1_000));
        assert_eq!(s.adds, u(500));
        assert_eq!(s.credit_units, 5);
        assert_eq!(
            bee_credits(u(1_000), s.cumulative, u(100), u(0)),
            Some(u(5))
        );
    }

    #[test]
    fn a_first_cheque_carries_the_deduction_and_credits_the_units() {
        let s = cheque_sums(u(0), None, 5, u(100), u(7)).unwrap();
        assert_eq!(s.cumulative, u(507));
        assert_eq!(s.adds, u(507));
        assert_eq!(s.credit_units, 5);
        assert_eq!(bee_credits(u(0), s.cumulative, u(100), u(7)), Some(u(5)));
    }

    #[test]
    fn a_retry_for_the_same_amount_is_the_same_cheque() {
        // 1_500 was refused; it was built on 1_000.
        let s = cheque_sums(u(1_500), Some(u(1_000)), 5, u(100), u(0)).unwrap();
        assert_eq!(s.cumulative, u(1_500));
        assert_eq!(s.adds, u(0), "nothing new is promised");
        assert_eq!(s.credit_units, 5);
        // A storer that kept the refused cheque refuses it again.
        assert_eq!(bee_credits(u(1_500), s.cumulative, u(100), u(0)), None);
    }

    #[test]
    fn a_retry_for_less_is_the_same_cheque_and_credits_its_full_amount() {
        let s = cheque_sums(u(1_500), Some(u(1_000)), 3, u(100), u(0)).unwrap();
        assert_eq!(s.cumulative, u(1_500), "never below the issued cumulative");
        assert_eq!(s.adds, u(0));
        assert_eq!(s.credit_units, 5, "the storer credits the whole cheque");
        assert_eq!(
            bee_credits(u(1_000), s.cumulative, u(100), u(0)),
            Some(u(5))
        );
    }

    #[test]
    fn a_retry_for_more_adds_only_the_difference() {
        let s = cheque_sums(u(1_500), Some(u(1_000)), 8, u(100), u(0)).unwrap();
        assert_eq!(s.cumulative, u(1_800));
        assert_eq!(s.adds, u(300));
        assert_eq!(s.credit_units, 8);
        // The storer did not keep the refused cheque: it credits all 8.
        assert_eq!(
            bee_credits(u(1_000), s.cumulative, u(100), u(0)),
            Some(u(8))
        );
        // It did keep it, and credited its 5 then: 3 more now, 8 in all.
        assert_eq!(
            bee_credits(u(1_500), s.cumulative, u(100), u(0)),
            Some(u(3))
        );
    }

    #[test]
    fn a_retry_of_a_refused_first_cheque_still_carries_the_deduction() {
        // The first cheque (507 on 0) was refused, so the storer still
        // asks for its deduction.
        let s = cheque_sums(u(507), Some(u(0)), 5, u(100), u(7)).unwrap();
        assert_eq!(s.cumulative, u(507));
        assert_eq!(s.adds, u(0));
        assert_eq!(s.credit_units, 5);
    }

    #[test]
    fn a_refused_retry_never_stacks_however_often_it_is_sent() {
        // What a storer that refuses and keeps every cheque can cash is
        // the one amount, not one amount for each attempt.
        let mut issued = u(1_000);
        let base = issued;
        for _ in 0..5 {
            let s = cheque_sums(issued, Some(base), 5, u(100), u(0)).unwrap();
            issued = s.cumulative;
        }
        assert_eq!(issued, u(1_500));
    }

    #[test]
    fn figures_that_make_no_cheque_are_refused() {
        assert_eq!(cheque_sums(u(0), None, 5, u(0), u(0)), None, "zero rate");
        assert_eq!(
            cheque_sums(u(100), Some(u(200)), 5, u(100), u(0)),
            None,
            "a base above the issued cumulative"
        );
        assert_eq!(
            cheque_sums(U256::MAX - 10, None, 5, u(100), u(0)),
            None,
            "overflow"
        );
        assert_eq!(cheque_sums(u(0), None, u64::MAX, U256::MAX, u(0)), None);
    }

    fn peer() -> PeerId {
        PeerId::random()
    }

    /// Put a cheque for `units` out on `t`, built on `built_on`, whose
    /// stream will end as `ending` says.
    fn out(t: &mut ChequeTrack, units: u64, built_on: u64, ending: Result<(), &'static str>) {
        let outcome = RateEmitOutcome {
            plur: u128::from(units) * 100,
            plur_u256: u(units * 100),
            rate: 100,
            cumulative: u(built_on + units * 100),
            built_on: u(built_on),
            credit_units: units,
        };
        t.put_out(&outcome, PendingVerdict::watch(async move { ending }));
    }

    #[tokio::test]
    async fn an_accepted_cheque_is_credit_and_leaves_nothing_open() {
        let mut t = ChequeTrack::new(peer());
        assert!(t.ready() && t.clean());
        out(&mut t, 5, 1_000, Ok(()));
        assert!(t.busy() && !t.ready());
        assert_eq!(t.inflight_units(), 5);
        let s = t.wait(Duration::from_secs(5)).await.unwrap();
        assert_eq!(s.verdict, Verdict::Accepted);
        assert_eq!(s.credit_units, 5);
        assert!(t.ready() && t.clean());
        assert_eq!(t.inflight_units(), 0);
        assert_eq!(t.retry_base, None);
        assert_eq!((t.tally.issued, t.tally.accepted), (1, 1));
        assert_eq!(t.tally.issued_plur, 500);
        assert_eq!(t.tally.accept_ms.len(), 1);
    }

    #[tokio::test]
    async fn a_refused_cheque_is_no_credit_and_the_retry_builds_on_its_base() {
        let mut t = ChequeTrack::new(peer());
        out(&mut t, 5, 1_000, Err("reset"));
        let s = t.wait(Duration::from_secs(5)).await.unwrap();
        assert_eq!(s.verdict, Verdict::Refused("reset".into()));
        assert_eq!(s.credit_units, 0);
        assert_eq!(t.retry_base, Some(u(1_000)));
        assert!(!t.busy());
        assert!(!t.clean(), "a cheque is out without an accept");
        assert!(!t.gave_up());
        assert!(!t.ready(), "the retry waits for its pause");
        assert_eq!((t.tally.accepted, t.tally.refused), (0, 1));
    }

    /// What a refused cheque was to credit is still to come, from a
    /// retry that adds nothing to what is issued: the caller must not
    /// count those units as money still to find.
    #[tokio::test]
    async fn a_refused_cheque_awaits_its_retry_with_its_units() {
        let mut t = ChequeTrack::new(peer());
        assert!(!t.retry_pending());
        assert_eq!(t.retry_units(), 0);

        out(&mut t, 5, 1_000, Err("reset"));
        assert!(!t.retry_pending(), "out, not refused yet");
        assert_eq!(t.inflight_units(), 5);
        t.wait(Duration::from_secs(5)).await.unwrap();
        assert!(t.retry_pending());
        assert_eq!((t.inflight_units(), t.retry_units()), (0, 5));

        // The retry is out: its units are those of a cheque in flight.
        out(&mut t, 5, 1_000, Ok(()));
        assert!(!t.retry_pending());
        assert_eq!((t.inflight_units(), t.retry_units()), (5, 0));
        t.wait(Duration::from_secs(5)).await.unwrap();
        assert!(!t.retry_pending());
        assert_eq!((t.inflight_units(), t.retry_units()), (0, 0));
        assert!(t.clean());
    }

    /// A connection that has stopped paying sends no retry.
    #[tokio::test]
    async fn no_retry_is_pending_once_the_paying_has_stopped() {
        let mut t = ChequeTrack::new(peer());
        for _ in 0..MAX_ATTEMPTS {
            out(&mut t, 5, 1_000, Err("reset"));
            t.wait(Duration::from_secs(5)).await.unwrap();
        }
        assert!(t.gave_up());
        assert!(!t.retry_pending());
        assert_eq!(t.retry_units(), 0);
    }

    #[tokio::test]
    async fn three_cheques_in_a_row_without_an_accept_stop_the_paying() {
        let mut t = ChequeTrack::new(peer());
        for attempt in 1..=MAX_ATTEMPTS {
            assert!(!t.gave_up());
            out(&mut t, 5, 1_000, Err("reset"));
            t.wait(Duration::from_secs(5)).await.unwrap();
            assert_eq!(t.failed_in_row, attempt);
        }
        assert!(t.gave_up());
        assert!(!t.ready());
        assert_eq!(t.tally.refused, u64::from(MAX_ATTEMPTS));
        assert_eq!(t.retry_base, Some(u(1_000)), "the base never moved");
    }

    #[tokio::test]
    async fn an_accept_after_a_refusal_starts_the_count_again() {
        let mut t = ChequeTrack::new(peer());
        out(&mut t, 5, 1_000, Err("reset"));
        t.wait(Duration::from_secs(5)).await.unwrap();
        out(&mut t, 5, 1_000, Ok(()));
        let s = t.wait(Duration::from_secs(5)).await.unwrap();
        assert_eq!(s.credit_units, 5);
        assert_eq!(t.failed_in_row, 0);
        assert!(t.clean() && t.ready());
        assert_eq!(
            (t.tally.issued, t.tally.accepted, t.tally.refused),
            (2, 1, 1)
        );
    }

    #[tokio::test]
    async fn a_cheque_that_gets_no_answer_stops_the_paying_at_once() {
        let mut t = ChequeTrack::new(peer());
        let outcome = RateEmitOutcome {
            plur: 500,
            plur_u256: u(500),
            rate: 100,
            cumulative: u(1_500),
            built_on: u(1_000),
            credit_units: 5,
        };
        let never = std::future::pending::<Result<(), &'static str>>();
        t.put_out(
            &outcome,
            PendingVerdict::watch_for(never, Duration::from_millis(30)),
        );
        assert_eq!(t.poll(), None, "not in yet");
        let s = t.wait(Duration::from_secs(5)).await.unwrap();
        assert_eq!(s.verdict, Verdict::Unanswered);
        assert_eq!(s.credit_units, 0);
        assert!(t.gave_up());
        assert_eq!(t.retry_base, Some(u(1_000)));
        assert_eq!(t.tally.unanswered, 1);
    }

    #[tokio::test]
    async fn a_verdict_that_is_not_in_is_waited_for_no_longer_than_asked() {
        let mut t = ChequeTrack::new(peer());
        let outcome = RateEmitOutcome {
            plur: 500,
            plur_u256: u(500),
            rate: 100,
            cumulative: u(1_500),
            built_on: u(1_000),
            credit_units: 5,
        };
        let never = std::future::pending::<Result<(), &'static str>>();
        t.put_out(&outcome, PendingVerdict::watch(never));
        assert_eq!(t.wait(Duration::from_millis(20)).await, None);
        assert!(t.busy(), "still out");
        t.abandon();
        assert!(!t.busy() && t.gave_up());
        assert_eq!(t.tally.unanswered, 1);
        assert_eq!(
            t.tally.issued,
            t.tally.accepted + t.tally.refused + t.tally.unanswered
        );
    }

    #[tokio::test]
    async fn a_failed_attempt_that_issued_nothing_still_counts_towards_stopping() {
        let mut t = ChequeTrack::new(peer());
        for _ in 0..MAX_ATTEMPTS {
            t.attempt_failed();
        }
        assert!(t.gave_up());
        assert_eq!(t.tally, ChequeTally::default());
    }
}
