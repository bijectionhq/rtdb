#[path = "write_retry_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod write_retry_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod write_retry_w41_step;
use write_retry_step as step;
use write_retry_w41_step::{AfterReceipt, Probe, after_receipt, probe};

use std::ops::ControlFlow;
use std::sync::Arc;

use async_trait::async_trait;
use rtdb_budget::memory::MemoryBudget;
use rtdb_tx_contract::diagnostic::RetainedAnomaly;
use rtdb_domain::admission::PermitProvenance;
use rtdb_tx_contract::transaction_result::TransactionResult;
use rtdb_tx_contract::receipt::Receipt;
use rtdb_database::transaction::{OrderedTransaction, ResolvedEffects};
use rtdb_tx_contract::transaction_api::settlement::Outcome;
use logkeeper_effects::{Monotonic, WallClock};
use {
    rtdb_value::{error::{AfterApply, Anomaly, BusyKind, ConflictKind, Key, Kind, Result, WriteEnd}, id::Place, outcome::{Audience, Fate, Outcome as Fated, Recourse}, position::TransactionKey}, rtdb_domain::{scope::DecisionScope, retry_identity::RetryIdentity},
    rtdb_domain::claim::evidence::Claim,
};
use tokio_util::sync::CancellationToken;

use crate::txn::{Submitting, undecided::{Cause, Next, after_undecided}};

/// Transactions submitted to the attachment's database, and their receipts.
#[async_trait]
pub trait Writer: Send + Sync {
    async fn transact(&self, request: OrderedTransaction, cancellation: &CancellationToken) -> Result<Receipt>;

    /// The receipt under `key` in receipt `namespace` its request anchored at `anchor`, which lives at that place
    /// (SHARD-v1 §7): across shards the writer reads it at the shard owning the place.
    async fn tx_status_at(&self, key: &RetryIdentity, namespace: [u8; 32], anchor: Place, cancellation: &CancellationToken) -> Result<Receipt>;
}

/// Resolution rounds under one key, including any supplied first resolution.
const MAX_UNREAD_RE_RESOLUTIONS: u32 = 16;

/// An attempt's resolution, keyed when it is sent.
pub struct ClaimedWrite {
    pub ops: ResolvedEffects,
    pub claim: Claim,
    pub visibility: DecisionScope,
}

/// What a write resolved before it was sent.
pub enum FirstAttempt {
    /// Nothing: every attempt resolves at a fresh read.
    None,
    /// The transaction's own resolution, which its client did not read: a conflict resolves it again.
    Unread(ClaimedWrite),
    /// The transaction's own resolution, which its client read: a conflict is the client's to retry.
    Read(ClaimedWrite),
}

/// Resolves a fresh attempt against the attachment the caller admitted.
#[async_trait]
pub trait ResolveAttempt: Send {
    async fn resolve(&mut self) -> Result<ClaimedWrite>;
}

/// Has `writer` decide the write under `submitting`'s one key, scoped to the principal's receipt `namespace`, and answers its outcome: a key the
/// writer decided for another body is answered as that decision's abort. A call that ends without a decision under the
/// key after any send of unknown fate reports the key's outcome unknown, keeping the reason it ended with. A reason that
/// tells of a legal hold is withheld from the client ([`told`]).
#[allow(clippy::too_many_arguments)]
pub async fn complete_write(
    writer: &dyn Writer, submitting: &mut Submitting, namespace: &[u8; 32], fingerprint: [u8; 32], admitted: Option<&PermitProvenance>,
    first: FirstAttempt, fresh: &mut dyn ResolveAttempt, clocks: SubmitClocks<'_>, conflicts: &InteractiveConflicts,
    memory: &Arc<MemoryBudget>, cancellation: &CancellationToken,
) -> std::result::Result<TransactionResult, WriteEnd> {
    let decided = decide(writer, submitting, namespace, fingerprint, admitted, first, fresh, clocks, conflicts, memory, cancellation).await;
    let (key, decided) = decided.map_err(|error| WriteEnd::answered(told(submitting.settle(error))))?;
    Ok(match decided {
        Decided::TakenKey(anchor) => taken_key(writer, &key, namespace, anchor, memory, cancellation).await,
        Decided::Receipt(receipt) => receipt_result(receipt, memory),
    }?)
}

/// The end of a write whose key the writer decided for another body. That body may have been applied, so no failure here says
/// that nothing was.
async fn taken_key(
    writer: &dyn Writer, key: &RetryIdentity, namespace: &[u8; 32], anchor: Place, memory: &Arc<MemoryBudget>,
    cancellation: &CancellationToken,
) -> AfterApply<TransactionResult> {
    let original = writer.tx_status_at(key, *namespace, anchor, cancellation).await?;
    let original = step::original(original.key == *key, original).ok_or_else(wrong_receipt)?;
    let error = Anomaly::from_code(crate::errors::IDEMPOTENCY_CONFLICT,
        "The idempotency key was used for a different transaction, which may have been applied; this one was not");
    let tx_key = tx_key(&original)?;
    Ok(TransactionResult::Aborted { tx_key, error: step::aborted(RetainedAnomaly::new(error, memory)?) })
}

/// Whether the error tells that a family legal hold stands or is being placed.
fn tells_a_hold(error: &Anomaly) -> bool {
    step::reveals_hold(matches!(error.kind, Kind::Conflict(ConflictKind::HoldGated)),
        matches!(error.kind, Kind::Busy(BusyKind::ErasureFenced)))
}

/// What the commit acts on in the error of a send that decided nothing.
fn cause(error: &Anomaly) -> Cause {
    let held = step::erase_held(matches!(error.kind, Kind::Busy(BusyKind::ErasureBehind)),
        matches!(error.kind, Kind::Busy(BusyKind::EraseStagingHeld)));
    step::send_cause(matches!(error.kind, Kind::Conflict(ConflictKind::KeyConflict)), held,
        Cause::KeyTaken, Cause::EraseHeld, Cause::Other)
}

/// The error a client reads in place of one it may not. It is built from the fate alone.
fn withheld(fate: Fate) -> Anomaly {
    let disclosure = match fate {
        Fate::Refused => step::Disclosure::Refusal,
        Fate::Unknown { .. } => step::Disclosure::Unknown,
        Fate::Transient => step::Disclosure::Deadline,
    };
    let (code, message) = step::public_reason(disclosure,
        (crate::txn::COMMIT_REFUSED, "The write was refused; not applied"),
        (crate::txn::COMMIT_COMPLETION_UNKNOWN, "The write outcome is unknown"),
        (crate::txn::COMMIT_DEADLINE_EXCEEDED, "The write was not decided in time; not applied"));
    Anomaly::from_code(code, message)
}

/// The error of an undecided call as its client reads it. The log keeps the code of a withheld one for the operator.
fn told(error: Anomaly) -> Anomaly {
    if tells_a_hold(&error) {
        tracing::info!(target: "rtdb::session::commit", code = %error.code.name, "A commit's reason was withheld from its client");
    }
    let fate = error.fate();
    let ended = Fated::<std::convert::Infallible, _>::undecided(fate, error)
        .redact_for_audience(Audience::Client, tells_a_hold, withheld);
    match ended.retry_boundary() {
        Ok(never) => match never {},
        Err((_, error)) => error,
    }
}

/// A session write's answer from the receipt its key was decided under: here, or at the original birth a rebound
/// name's client key was bound to.
pub(crate) fn receipt_result(receipt: Receipt, memory: &Arc<MemoryBudget>) -> AfterApply<TransactionResult> {
    match receipt.outcome {
        Outcome::Then => Ok(TransactionResult::Committed { tx_key: tx_key(&receipt)? }),
        Outcome::Refused { ref error } => {
            let error = RetainedAnomaly::new(error.clone(), memory)?;
            Ok(TransactionResult::Aborted { tx_key: tx_key(&receipt)?, error: step::aborted(error) })
        }
        ref outcome => Err(Anomaly::from_code(crate::errors::SESSION_OUTCOME, format!("A session write settled {outcome:?}")).into()),
    }
}

/// The clocks a submission's budget and pauses read (pass G's ports).
#[derive(Clone, Copy)]
pub struct SubmitClocks<'a> {
    pub wall: &'a dyn WallClock,
    pub monotonic: &'a dyn Monotonic,
}

/// How a write's attempts ended: the writer's receipt for one, or the key of one it decided for other operations,
/// with the place the attempt was anchored at, where that decision's receipt lives.
enum Decided {
    Receipt(Receipt),
    TakenKey(Place),
}

/// Has `writer` decide the write under its single logical key (`submitting.key().ledger_key()` in the principal's receipt
/// `namespace`, the ledger slot a Native keyed write of the same actor decides in), with the key's
/// horizon on every request, re-resolving unread claim conflicts under the same key and resubmitting non-deciding
/// replies through [`submit`] (Pass N §3.1, N-2, N-6: one key per logical transaction, no attempt keys). Every request
/// carries the provenance of the Permit that `admitted` the write, which the writer commits with its events.
/// An unrecorded claim conflict decides nothing under the key: it leaves an earlier send of unknown fate in doubt.
#[allow(clippy::too_many_arguments)]
async fn decide(
    writer: &dyn Writer, submitting: &mut Submitting, namespace: &[u8; 32], fingerprint: [u8; 32], admitted: Option<&PermitProvenance>,
    mut first: FirstAttempt,
    fresh: &mut dyn ResolveAttempt, clocks: SubmitClocks<'_>, conflicts: &InteractiveConflicts, memory: &Arc<MemoryBudget>,
    cancellation: &CancellationToken,
) -> Result<(RetryIdentity, Decided)> {
    let read = matches!(first, FirstAttempt::Read(_));
    let key = submitting.key().ledger_key();
    let mut anchor = match &first {
        FirstAttempt::Read(resolved) | FirstAttempt::Unread(resolved) => resolved.ops.anchor(),
        FirstAttempt::None => Place::Home,
    };
    let attempts = Attempts { writer, namespace, fingerprint, admitted, clocks, memory, cancellation };
    for round in 0..MAX_UNREAD_RE_RESOLUTIONS {
        attempts.admit_attempt(submitting, &key, anchor, round).await?;
        let (at, outcome) = attempts.send_attempt(submitting, &key, &mut first, fresh).await?;
        anchor = at;
        if let ControlFlow::Break(decided) = finish_attempt(outcome, anchor, read, conflicts)? {
            return Ok((key, decided));
        }
    }
    Err(serialization_failure())
}

/// The writer, authority and resources shared by every resolution of one submission.
struct Attempts<'a> {
    writer: &'a dyn Writer,
    namespace: &'a [u8; 32],
    fingerprint: [u8; 32],
    admitted: Option<&'a PermitProvenance>,
    clocks: SubmitClocks<'a>,
    memory: &'a Arc<MemoryBudget>,
    cancellation: &'a CancellationToken,
}

impl Attempts<'_> {
    async fn admit_attempt(&self, submitting: &mut Submitting, key: &RetryIdentity, anchor: Place, round: u32) -> Result<()> {
        let before = match probe(submitting.key().resumable(), round) {
            Probe::Skip => None,
            Probe::First => Some(submitting.unasked()),
            Probe::Repeat => Some(submitting.standing()),
        };
        submitting.admit(self.clocks.wall, self.clocks.monotonic, self.cancellation)?;
        if let Some(before) = before {
            match self.probe_status(key, anchor).await {
                step::RetryStatus::WrongKey => return Err(wrong_receipt()),
                step::RetryStatus::Occupied => { submitting.unasked(); }
                step::RetryStatus::Missed => submitting.missed(before),
                step::RetryStatus::Unknown(error) => return Err(error.with_prior_use_unknown()),
            }
        }
        Ok(())
    }

    async fn probe_status(&self, key: &RetryIdentity, anchor: Place) -> step::RetryStatus<Anomaly> {
        // Status names a slot. Only the writer's comparison can attribute its outcome to this request.
        if rtdb_buggify::buggify!("session::delay_retry_status") {
            rtdb_effects::yield_now().await;
        }
        let status = self.writer.tx_status_at(key, *self.namespace, anchor, self.cancellation).await;
        let observed = rtdb_tx_contract::receipt_status::optional_receipt(status)
            .map(|receipt| receipt.map(|receipt| receipt.key == *key));
        step::retry_status(observed)
    }

    async fn send_attempt(
        &self, submitting: &mut Submitting, key: &RetryIdentity, first: &mut FirstAttempt, fresh: &mut dyn ResolveAttempt,
    ) -> Result<(Place, Option<Receipt>)> {
        let Self { writer, namespace, fingerprint, admitted, clocks, memory, cancellation } = *self;
        let started = clocks.monotonic.now();
        let resolved = match std::mem::replace(first, FirstAttempt::None) {
            FirstAttempt::Read(resolved) | FirstAttempt::Unread(resolved) => resolved,
            FirstAttempt::None => match fresh.resolve().await {
                Ok(resolved) => resolved,
                Err(error) => return Err(failed_unsent(writer, submitting.key(), namespace, error, cancellation).await.into_anomaly()),
            },
        };
        let anchor = resolved.ops.anchor();
        let request = resolved.ops.guarded(key.clone(), resolved.claim, fingerprint, memory)?
            .with_receipt_namespace(*namespace)
            .with_visibility(resolved.visibility)
            .with_permit_provenance(admitted.cloned())?;
        let resolved_at = clocks.monotonic.now();
        if rtdb_buggify::buggify!("session::race_guarded_submit") {
            rtdb_effects::yield_now().await;
        }
        let outcome = submit(writer, submitting, key, request, clocks, cancellation).await;
        tracing::debug!(target: "rtdb::session::commit",
            resolve_us = resolved_at.saturating_duration_since(started).as_micros() as u64,
            decide_us = clocks.monotonic.now().saturating_duration_since(resolved_at).as_micros() as u64);
        Ok((anchor, outcome?))
    }
}

fn finish_attempt(outcome: Option<Receipt>, anchor: Place, read: bool, conflicts: &InteractiveConflicts) -> Result<ControlFlow<Decided>> {
    let Some(receipt) = outcome else { return Ok(ControlFlow::Break(Decided::TakenKey(anchor))); };
    let conflicted = matches!(receipt.outcome, Outcome::Otherwise { .. });
    match after_receipt(conflicted, crate::txn::basis::resolves_again(read)) {
        AfterReceipt::Answers => Ok(ControlFlow::Break(Decided::Receipt(receipt))),
        AfterReceipt::Refuses => Err(conflicts.refuse()),
        AfterReceipt::ResolvesAgain => Ok(ControlFlow::Continue(())),
    }
}

fn wrong_receipt() -> Anomaly {
    Anomaly::from_code(crate::errors::SESSION_OUTCOME, "The writer answered another retry identity").with_prior_use_unknown()
}

/// The end of a write that failed before it was sent. Under a client key an earlier call can have applied the same write,
/// and its rows can be why this one fails. The key is asked for after the failure, and a miss shows that no send which the
/// log held by then did it. It says nothing of an earlier send that is still on its way (`NotAppliedHoldsForItsSend`).
pub(super) async fn failed_unsent(
    writer: &dyn Writer, key: &crate::txn::SubmissionKey, namespace: &[u8; 32], error: Anomaly, cancellation: &CancellationToken,
) -> WriteEnd {
    if let Some(absent) = step::prior_key(key.resumable(), Key::Absent) {
        return WriteEnd::before(error, absent);
    }
    let reply = writer.tx_status_at(&key.ledger_key(), *namespace, Place::Home, cancellation).await;
    let status = step::lookup_status(rtdb_tx_contract::receipt_status::optional_receipt(reply));
    WriteEnd::before(error, step::comparison(status, Key::Compared, Key::Uncompared))
}

/// Sends `request` under its single key until the writer decides it, resubmitting after in-doubt sends and retryable
/// non-deciding replies within `submitting`'s budget (Pass N §3.1 N-6).
/// The caller controls backoff for physical erasure and retries the receipt if staging holds it.
/// Returns `None` when the writer reports `Kind::Conflict(ConflictKind::KeyConflict)`.
/// A reply that may have applied without saying how to settle it, such as a fault, ends the call in doubt.
async fn submit(
    writer: &dyn Writer, submitting: &mut Submitting, key: &RetryIdentity, request: OrderedTransaction, clocks: SubmitClocks<'_>,
    cancellation: &CancellationToken,
) -> Result<Option<Receipt>> {
    loop {
        submitting.admit(clocks.wall, clocks.monotonic, cancellation)?;
        let outcome = submitting.send(cancellation, || writer.transact(request.clone(), cancellation)).await?
            .bind(|receipt| attributed(receipt, key));
        let (fate, error) = match outcome {
            Fated::Decided(receipt) => return Ok(Some(receipt)),
            Fated::Refused(error) => (Fate::Refused, error),
            Fated::UnknownFate { recourse, evidence } => (Fate::Unknown { recourse }, evidence),
            Fated::Transient(error) => (Fate::Transient, error),
        };
        match after_undecided(fate, cause(&error)) {
            Next::TakenKey => return Ok(None),
            Next::Stop => return Err(error),
            Next::Again => submitting.not_decided(&error, clocks.wall, clocks.monotonic, cancellation).await?,
            Next::InDoubt => {
                pause_in_doubt().await;
                submitting.in_doubt(&error, clocks.wall, clocks.monotonic, cancellation).await?;
            }
        }
    }
}

/// A receipt answers only the key that was sent. The receipt of another key leaves the send in doubt.
fn attributed(receipt: Receipt, key: &RetryIdentity) -> Fated<Receipt, Anomaly> {
    if receipt.key == *key {
        Fated::Decided(receipt)
    } else {
        Fated::UnknownFate { recourse: Recourse::Resolve, evidence: wrong_receipt() }
    }
}

/// Lets a simulated run delay the send that follows one of unknown fate.
async fn pause_in_doubt() {
    if rtdb_buggify::buggify!("session::delay_uncertain_retry") {
        rtdb_effects::yield_now().await;
    }
}

fn tx_key(receipt: &Receipt) -> AfterApply<TransactionKey> {
    receipt.basis.version().transaction_key(receipt.system_time)
        .ok_or_else(|| Anomaly::from_code(crate::errors::SESSION_OUTCOME, "A receipt's position exceeds a transaction id").into())
}

fn serialization_failure() -> Anomaly {
    Anomaly::from_code(
        crate::errors::SERIALIZATION_FAILURE,
        "The database kept changing between the write's read and its decision",
    )
}

/// Passive: the transactions refused at commit after their client read inside them, on one node.
/// The node owns it (`DatabaseFactory`) and every attachment it opens shares it, so two nodes in one process, a
/// simulation's or a test's, never count each other's refusals (lane 14, wave-4 census S1).
#[derive(Debug, Default)]
pub struct InteractiveConflicts(std::sync::atomic::AtomicU64);

impl InteractiveConflicts {
    /// The refusals counted so far.
    pub fn count(&self) -> u64 { self.0.load(std::sync::atomic::Ordering::Relaxed) }

    /// The database changed after a transaction read it: only its client can tell whether what it read still holds.
    /// Counts the refusal.
    fn refuse(&self) -> Anomaly {
        self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Anomaly::from_code(
            crate::errors::SERIALIZATION_FAILURE,
            "The database changed after the transaction read it",
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::time::Duration;
    use rtdb_value::{error::{Code, FaultKind, InterruptedKind, OutcomeEffect, Retry}, timestamp::Timestamp};
    use crate::txn::{ClientKey, SubmissionKey};

    const ALICE: [u8; 32] = [0xA1; 32];

    fn client_key() -> SubmissionKey {
        SubmissionKey::Client(ClientKey::until(Timestamp::MAX, b"order-7-nonce-16").unwrap())
    }

    fn now() -> Timestamp {
        Timestamp(rtdb_effects::system::wall().now().as_micros())
    }

    fn submitting(key: SubmissionKey) -> Submitting {
        Submitting::new(key, now(), None, clocks().monotonic.now())
    }

    fn clocks() -> SubmitClocks<'static> {
        let wall: &'static Arc<dyn WallClock> = Box::leak(Box::new(rtdb_effects::system::wall()));
        let monotonic: &'static Arc<dyn logkeeper_effects::Monotonic> = Box::leak(Box::new(rtdb_effects::system::monotonic()));
        SubmitClocks { wall: wall.as_ref(), monotonic: monotonic.as_ref() }
    }

    const KEY_CONFLICT: Code = Code::new(
        "rtdb.tx/key-conflict",
        Kind::Conflict(ConflictKind::KeyConflict),
    );

    /// A writer that decides each fresh key with the next of `decisions`, answers a decided key from its receipt, and
    /// leaves outcomes unknown while `down`.
    #[derive(Default)]
    struct Receipts {
        decided: BTreeMap<RetryIdentity, ([u8; 32], Receipt)>,
        decisions: std::collections::VecDeque<Outcome>,
        refusal: Option<Anomaly>,
        status_error: Option<Anomaly>,
        applied: usize,
        /// Goes down once it applies a write, before answering it.
        down_after_applying: bool,
        down: bool,
        /// The anchor of every receipt lookup, in order.
        anchors: Vec<Place>,
        /// The receipt namespace of every receipt lookup, in order.
        namespaces: Vec<[u8; 32]>,
        /// Holds the next request undelivered and answers its send with an unknown outcome.
        hold_next: bool,
        cancel_after_handoff: bool,
        /// Requests held undelivered, which the test may deliver late.
        held: Vec<OrderedTransaction>,
        /// Replies that decide nothing, answered in order before any lookup, then `repeat` while it is set.
        scripted: std::collections::VecDeque<Anomaly>,
        repeat: Option<Anomaly>,
        /// The reply to a fresh key once `decisions` is exhausted.
        undecided: Option<Anomaly>,
    }

    #[derive(Default)]
    struct FakeWriter(std::sync::Mutex<Receipts>);

    fn unknown_outcome() -> Anomaly {
        Anomaly::from_code(
            Code::new("rtdb.session/completion-unknown", Kind::Interrupted(InterruptedKind::CompletionUnknown)),
            "The write outcome is unknown",
        )
    }

    #[async_trait]
    impl Writer for FakeWriter {
        async fn transact(&self, request: OrderedTransaction, cancellation: &CancellationToken) -> Result<Receipt> {
            let mut writer = self.0.lock().unwrap();
            if std::mem::take(&mut writer.cancel_after_handoff) {
                writer.held.push(request);
                cancellation.cancel();
                return Err(Anomaly::from_code(rtdb_database::errors::REQUEST_CANCELLED, "writer stopped"));
            }
            if writer.hold_next {
                writer.hold_next = false;
                writer.held.push(request);
                return Err(unknown_outcome());
            }
            if let Some(reply) = writer.scripted.pop_front().or_else(|| writer.repeat.clone()) { return Err(reply); }
            let request = request.into_kernel_request();
            if writer.down { return Err(unknown_outcome()); }
            let fingerprint = request.request_digest.unwrap();
            if let Some((decided, receipt)) = writer.decided.get(&request.key) {
                if *decided != fingerprint { return Err(Anomaly::from_code(KEY_CONFLICT, "taken")); }
                let mut replay = receipt.clone();
                replay.replayed = true;
                return Ok(replay);
            }
            if let Some(refusal) = writer.refusal.take() { return Err(refusal); }
            if writer.decisions.is_empty() && let Some(reply) = writer.undecided.clone() { return Err(reply); }
            let outcome = writer.decisions.pop_front().unwrap();
            let applies = outcome == Outcome::Then;
            let receipt = Receipt {
                key: request.key.clone(), basis: rtdb_value::coord::Cut::new([1; 16], writer.decided.len() as u64 + 1),
                system_time: Timestamp(1), outcome: outcome.clone(), replayed: false, erasure: None, adapter: None,
                cancelled_deadlines: Vec::new(), reservation_guard: None, admission: None, decision: None,
            };
            if !matches!(outcome, Outcome::Otherwise { .. }) {
                writer.decided.insert(request.key, (fingerprint, receipt.clone()));
            }
            if applies {
                writer.applied += 1;
                if writer.down_after_applying { writer.down = true; return Err(unknown_outcome()); }
            }
            Ok(receipt)
        }

        async fn tx_status_at(&self, key: &RetryIdentity, namespace: [u8; 32], anchor: Place, _: &CancellationToken) -> Result<Receipt> {
            let mut writer = self.0.lock().unwrap();
            writer.anchors.push(anchor);
            writer.namespaces.push(namespace);
            if let Some(error) = writer.status_error.take() { return Err(error); }
            if writer.down { return Err(unknown_outcome()); }
            writer.decided.get(key).map(|(_, receipt)| {
                let mut replay = receipt.clone();
                replay.replayed = true;
                replay
            })
                .ok_or_else(|| Anomaly::from_code(rtdb_tx_contract::errors::UNKNOWN_TRANSACTION, "No outcome is recorded"))
        }

    }

    /// Resolves every attempt to an empty write anchored at its place.
    struct AnchoredAt(Place);

    #[async_trait]
    impl ResolveAttempt for AnchoredAt {
        async fn resolve(&mut self) -> Result<ClaimedWrite> {
            Ok(ClaimedWrite { ops: ResolvedEffects::from((Vec::new(), Vec::new())).anchored_at(self.0), claim: Claim::from_bytes(vec![1]), visibility: DecisionScope::unrestricted() })
        }
    }

    #[tokio::test]
    async fn a_taken_key_s_original_is_read_at_the_place_its_attempt_was_anchored() {
        const AT: Place = Place::At([0x50, 0, 0, 0]);
        let writer = FakeWriter::default();
        writer.0.lock().unwrap().decisions = [Outcome::Then].into();
        let memory = MemoryBudget::new(1 << 20);
        let (_, first) = decide(&writer, &mut submitting(client_key()), &ALICE, [9; 32], None, FirstAttempt::None, &mut AnchoredAt(AT), clocks(), &InteractiveConflicts::default(), &memory, &CancellationToken::new())
            .await.unwrap();
        assert!(matches!(first, Decided::Receipt(_)));
        assert_eq!(writer.0.lock().unwrap().anchors, vec![Place::Home], "before any resolution the write's anchor is unknown");

        let other = complete_write(&writer, &mut submitting(client_key()), &ALICE, [8; 32], None, FirstAttempt::None, &mut AnchoredAt(AT), clocks(), &InteractiveConflicts::default(), &memory, &CancellationToken::new())
            .await.unwrap();
        assert!(matches!(other, TransactionResult::Aborted { .. }));
        assert_eq!(writer.0.lock().unwrap().anchors.last(), Some(&AT), "the decided key's receipt lives at its attempt's anchor");
        assert!(writer.0.lock().unwrap().namespaces.iter().all(|namespace| *namespace == ALICE),
            "every lookup reads the principal's receipt namespace, the slot a Control birth binding names");

        let before = writer.0.lock().unwrap().anchors.len();
        let read = FirstAttempt::Unread(ClaimedWrite { ops: ResolvedEffects::from((Vec::new(), Vec::new())).anchored_at(AT), claim: Claim::from_bytes(vec![1]), visibility: DecisionScope::unrestricted() });
        complete_write(&writer, &mut submitting(client_key()), &ALICE, [9; 32], None, read, &mut AnchoredAt(AT), clocks(), &InteractiveConflicts::default(), &memory, &CancellationToken::new()).await.unwrap();
        assert_eq!(writer.0.lock().unwrap().anchors[before], AT, "a first resolution's anchor is where its receipt is looked up first");
    }

    /// Resolves every attempt to the same empty write, counting them.
    #[derive(Default)]
    struct Resolutions(usize);

    #[async_trait]
    impl ResolveAttempt for Resolutions {
        async fn resolve(&mut self) -> Result<ClaimedWrite> {
            self.0 += 1;
            Ok(ClaimedWrite { ops: ResolvedEffects::from((Vec::new(), Vec::new())), claim: Claim::from_bytes(vec![1]), visibility: DecisionScope::unrestricted() })
        }
    }

    async fn run(writer: &FakeWriter, resolutions: &mut Resolutions) -> Result<(rtdb_domain::retry_identity::RetryIdentity, Decided)> {
        run_within(writer, resolutions, None).await
    }

    async fn run_within(writer: &FakeWriter, resolutions: &mut Resolutions, timeout: Option<Duration>) -> Result<(rtdb_domain::retry_identity::RetryIdentity, Decided)> {
        let mut submitting = Submitting::new(client_key(), now(), timeout, clocks().monotonic.now());
        decide(writer, &mut submitting, &ALICE, [9; 32], None, FirstAttempt::None, resolutions, clocks(), &InteractiveConflicts::default(), &MemoryBudget::new(1 << 20), &CancellationToken::new()).await
    }

    #[tokio::test]
    async fn only_the_selected_history_miss_allows_resolution_after_a_failed_lookup() {
        for failure in [
            overloaded(),
            Anomaly::from_code(Kind::Unavailable(rtdb_value::error::UnavailableKind::LogUnavailable).code(), "no quorum"),
            Anomaly::from_code(Code::new("rtdb/transaction-pending", Kind::Busy(BusyKind::Busy)), "in flight"),
            Anomaly::from_code(Code::new("rtdb/missing-route", Kind::NotFound(rtdb_value::error::NotFoundKind::NotFound)), "route"),
            Anomaly::from_code(rtdb_tx_contract::errors::UNKNOWN_TRANSACTION, "incomplete").with_prior_use_unknown(),
        ] {
            let writer = FakeWriter::default();
            let code = failure.code.clone();
            writer.0.lock().unwrap().status_error = Some(failure);
            let mut resolutions = Resolutions::default();
            let error = run(&writer, &mut resolutions).await.err().unwrap();
            assert_eq!(error.code, code);
            assert!(error.prior_use_unknown());
            assert_eq!(resolutions.0, 0);
        }
    }

    #[tokio::test]
    async fn a_key_only_hit_cannot_answer_a_changed_intent_when_resolution_fails() {
        struct Failed;
        #[async_trait]
        impl ResolveAttempt for Failed {
            async fn resolve(&mut self) -> Result<ClaimedWrite> { Err(serialization_failure()) }
        }
        let writer = FakeWriter::default();
        writer.0.lock().unwrap().decisions.push_back(Outcome::Then);
        let (key, Decided::Receipt(first)) = run(&writer, &mut Resolutions::default()).await.unwrap() else { panic!() };
        let error = complete_write(&writer, &mut submitting(client_key()), &ALICE, [8; 32], None,
            FirstAttempt::None, &mut Failed, clocks(), &InteractiveConflicts::default(),
            &MemoryBudget::new(1 << 20), &CancellationToken::new()).await.err().unwrap().into_anomaly();
        assert!(error.prior_use_unknown());
        for _ in 0..2 {
            let (retry, Decided::Receipt(answer)) = run(&writer, &mut Resolutions::default()).await.unwrap() else { panic!() };
            assert_eq!(retry, key);
            assert!(answer.replayed);
            assert_eq!(answer.basis, first.basis);
        }
        assert_eq!(writer.0.lock().unwrap().applied, 1);
    }

    /// Fails as an insert does that meets the row of the earlier send, which is applied meanwhile where `applies` holds it.
    struct MeetsItsRow<'a> {
        writer: &'a FakeWriter,
        applies: Option<OrderedTransaction>,
    }

    #[async_trait]
    impl ResolveAttempt for MeetsItsRow<'_> {
        async fn resolve(&mut self) -> Result<ClaimedWrite> {
            if let Some(earlier) = self.applies.take() { self.writer.transact(earlier, &CancellationToken::new()).await?; }
            Err(Anomaly::from_code(Kind::Conflict(ConflictKind::Duplicate).code(), "The row exists"))
        }
    }

    #[tokio::test]
    async fn a_retry_that_fails_on_the_rows_of_its_first_send_does_not_say_that_nothing_was_applied() {
        for lands in [true, false] {
            let writer = FakeWriter::default();
            {
                let mut state = writer.0.lock().unwrap();
                state.hold_next = true;
                state.repeat = Some(overloaded());
                state.decisions.push_back(Outcome::Then);
            }
            commit(&writer, FirstAttempt::None, Some(Duration::from_millis(50))).await.err().unwrap();
            let first = {
                let mut state = writer.0.lock().unwrap();
                state.repeat = None;
                state.held.pop().unwrap()
            };
            let mut fresh = MeetsItsRow { writer: &writer, applies: lands.then_some(first) };
            let error = complete_write(&writer, &mut submitting(client_key()), &ALICE, [9; 32], None, FirstAttempt::None, &mut fresh,
                clocks(), &InteractiveConflicts::default(), &MemoryBudget::new(1 << 20), &CancellationToken::new()).await.err().unwrap().into_anomaly();
            assert_eq!(error.kind, Kind::Conflict(ConflictKind::Duplicate));
            assert_eq!(error.effect(), if lands { OutcomeEffect::MayHaveApplied } else { OutcomeEffect::NotApplied });
        }
    }

    #[tokio::test]
    async fn a_client_key_is_in_doubt_until_it_was_looked_up() {
        let stopped = CancellationToken::new();
        stopped.cancel();
        for (key, effect) in [
            (client_key(), OutcomeEffect::MayHaveApplied),
            (SubmissionKey::for_commit(None, now(), None), OutcomeEffect::NotApplied),
        ] {
            let writer = FakeWriter::default();
            let error = complete_write(&writer, &mut submitting(key), &ALICE, [9; 32], None, FirstAttempt::None, &mut Resolutions::default(),
                clocks(), &InteractiveConflicts::default(), &MemoryBudget::new(1 << 20), &stopped).await.err().unwrap();
            assert_eq!(error.effect(), effect);
            assert!(writer.0.lock().unwrap().anchors.is_empty());
        }
    }

    #[tokio::test]
    async fn erasure_refusals_reach_the_sql_caller_without_resubmitting_the_write() {
        for kind in [
            Kind::Conflict(ConflictKind::UnitErasedSinceDecision),
            Kind::Busy(BusyKind::ErasureBehind),
            Kind::Busy(BusyKind::EraseStagingHeld),
        ] {
            let writer = FakeWriter::default();
            {
                let mut receipts = writer.0.lock().unwrap();
                receipts.refusal = Some(Anomaly::from_code(kind.code(), "erasure refusal"));
                receipts.decisions.push_back(Outcome::Then);
            }
            let refused = run(&writer, &mut Resolutions::default()).await.err().expect("the caller receives the refusal");
            assert_eq!(refused.kind, kind);
            assert_eq!(writer.0.lock().unwrap().applied, 0);
        }
    }

    #[tokio::test]
    async fn a_client_retry_after_the_node_crashed_mid_loop_is_answered_under_the_same_key_and_applies_nothing_again() {
        let writer = FakeWriter::default();
        {
            let mut receipts = writer.0.lock().unwrap();
            receipts.decisions = [Outcome::Otherwise { failed: vec![0] }, Outcome::Then].into();
            receipts.down_after_applying = true;
        }
        let unanswered = run_within(&writer, &mut Resolutions::default(), Some(Duration::from_millis(50))).await.err().unwrap();
        assert_eq!(unanswered.kind, Kind::Interrupted(InterruptedKind::CompletionUnknown));
        writer.0.lock().unwrap().down = false;

        let mut resolutions = Resolutions::default();
        let (key, Decided::Receipt(answer)) = run(&writer, &mut resolutions).await.unwrap() else { panic!("the retry is answered a receipt") };
        let wire = client_key().ledger_key();
        assert_eq!(key, wire, "one key per logical transaction is kept across conflicts and retries");
        assert_eq!((answer.outcome, answer.replayed), (Outcome::Then, true));
        assert_eq!(answer.basis, writer.0.lock().unwrap().decided[&wire].1.basis);
        assert_eq!(writer.0.lock().unwrap().applied, 1, "nothing is applied twice");
        assert!(writer.0.lock().unwrap().decisions.is_empty(), "the retry decides nothing new");
        assert_eq!(resolutions.0, 1);
    }

    #[tokio::test]
    async fn an_unknown_outcome_is_sent_again_under_the_same_key_and_answered_from_it() {
        let writer = FakeWriter::default();
        {
            let mut receipts = writer.0.lock().unwrap();
            receipts.decisions = [Outcome::Then].into();
            receipts.down_after_applying = true;
        }
        let recover = async {
            tokio::time::sleep(Duration::from_millis(5)).await;
            writer.0.lock().unwrap().down = false;
        };
        let mut resolutions = Resolutions::default();
        let (decided, ()) = tokio::join!(run(&writer, &mut resolutions), recover);
        let (key, Decided::Receipt(answer)) = decided.unwrap() else { panic!("the write is answered a receipt") };
        assert_eq!(key, client_key().ledger_key());
        assert_eq!((answer.outcome, answer.replayed), (Outcome::Then, true));
        assert_eq!(writer.0.lock().unwrap().applied, 1);
    }

    #[tokio::test]
    async fn a_supplied_unread_resolution_spends_the_first_of_sixteen_rounds() {
        for conflicts in [15usize, 16] {
            let writer = FakeWriter::default();
            {
                let mut state = writer.0.lock().unwrap();
                state.decisions.extend((0..conflicts).map(|_| Outcome::Otherwise { failed: vec![0] }));
                state.decisions.push_back(Outcome::Then);
            }
            let first = FirstAttempt::Unread(Resolutions::default().resolve().await.unwrap());
            let mut fresh = Resolutions::default();
            let result = decide(&writer, &mut submitting(client_key()), &ALICE, [9; 32], None, first,
                &mut fresh, clocks(), &InteractiveConflicts::default(), &MemoryBudget::new(1 << 20),
                &CancellationToken::new()).await;
            assert_eq!(fresh.0, 15);
            let state = writer.0.lock().unwrap();
            assert_eq!(state.anchors.len(), 16);
            if conflicts == 15 {
                assert!(matches!(result, Ok((_, Decided::Receipt(_)))));
                assert_eq!(state.applied, 1);
            } else {
                assert_eq!(result.err().unwrap().kind, Kind::Conflict(ConflictKind::SerializationFailure));
                assert!(state.decided.is_empty());
                assert_eq!(state.decisions.len(), 1);
            }
        }
    }

    #[tokio::test]
    async fn a_conflict_on_a_transaction_its_client_read_is_refused_40001_at_once_and_counted() {
        let writer = FakeWriter::default();
        writer.0.lock().unwrap().decisions = [Outcome::Otherwise { failed: vec![0] }].into();
        let conflicts = InteractiveConflicts::default();
        let mut resolutions = Resolutions::default();
        let read = FirstAttempt::Read(ClaimedWrite { ops: ResolvedEffects::from((Vec::new(), Vec::new())), claim: Claim::from_bytes(vec![1]), visibility: DecisionScope::unrestricted() });
        let mut minted = submitting(SubmissionKey::for_commit(None, now(), None));
        let refused = decide(&writer, &mut minted, &ALICE, [9; 32], None, read, &mut resolutions, clocks(), &conflicts, &MemoryBudget::new(1 << 20), &CancellationToken::new()).await.err().unwrap();
        assert_eq!(refused.code.name, "rtdb.session/serialization-failure");
        assert_eq!(refused.kind, Kind::Conflict(ConflictKind::SerializationFailure));
        assert_eq!(resolutions.0, 0, "the transaction is not resolved again");
        assert_eq!(conflicts.count(), 1, "the node that refused counts it once");
    }

    #[tokio::test]
    async fn a_decision_that_cannot_be_exposed_is_not_a_definite_refusal() {
        let writer = FakeWriter::default();
        writer.0.lock().unwrap().decisions.push_back(Outcome::Then);
        commit(&writer, FirstAttempt::None, None).await.unwrap();
        {
            let mut rows = writer.0.lock().unwrap();
            let (_, receipt) = rows.decided.get_mut(&client_key().ledger_key()).unwrap();
            receipt.basis = rtdb_value::coord::Cut::new(receipt.basis.database_id(), u64::MAX);
        }
        let error = commit(&writer, FirstAttempt::None, None).await.err().unwrap();
        assert_eq!(error.code, crate::errors::SESSION_OUTCOME);
        assert!(error.prior_use_unknown());
        assert_eq!(error.retry(), Retry::ResolveFirst);
        assert_eq!(writer.0.lock().unwrap().applied, 1);
    }

    #[tokio::test]
    async fn another_write_under_a_decided_key_is_refused_rather_than_answered() {
        let writer = FakeWriter::default();
        writer.0.lock().unwrap().decisions = [Outcome::Then].into();
        run(&writer, &mut Resolutions::default()).await.unwrap();
        let other = decide(&writer, &mut submitting(client_key()), &ALICE, [8; 32], None, FirstAttempt::None, &mut Resolutions::default(), clocks(), &InteractiveConflicts::default(), &MemoryBudget::new(1 << 20), &CancellationToken::new()).await;
        assert!(matches!(other, Ok((_, Decided::TakenKey(Place::Home)))));
    }

    async fn commit(writer: &FakeWriter, first: FirstAttempt, timeout: Option<Duration>) -> Result<TransactionResult> {
        let mut submitting = Submitting::new(client_key(), now(), timeout, clocks().monotonic.now());
        complete_write(writer, &mut submitting, &ALICE, [9; 32], None, first, &mut Resolutions::default(), clocks(), &InteractiveConflicts::default(), &MemoryBudget::new(1 << 20), &CancellationToken::new()).await
            .map_err(WriteEnd::into_anomaly)
    }

    fn overloaded() -> Anomaly {
        Anomaly::overloaded(rtdb_value::error::Overload::Connections, "limit reached")
    }

    #[tokio::test]
    async fn an_overloaded_resend_after_a_held_send_reports_the_outcome_unknown_and_the_held_send_may_still_apply() {
        let writer = FakeWriter::default();
        {
            let mut receipts = writer.0.lock().unwrap();
            receipts.decisions = [Outcome::Then].into();
            receipts.hold_next = true;
            receipts.repeat = Some(overloaded());
        }
        let ended = commit(&writer, FirstAttempt::None, Some(Duration::from_millis(50))).await.err().expect("no send was decided");
        assert_eq!(ended.kind, Kind::Interrupted(InterruptedKind::CompletionUnknown));
        assert_eq!(ended.effect(), OutcomeEffect::MayHaveApplied);

        let held = {
            let mut receipts = writer.0.lock().unwrap();
            receipts.repeat = None;
            receipts.held.pop().expect("the first send was held")
        };
        let late = writer.transact(held, &CancellationToken::new()).await.unwrap();
        assert_eq!(late.outcome, Outcome::Then, "the held send applies after the call ended");
        assert_eq!(writer.0.lock().unwrap().applied, 1);
    }

    #[tokio::test]
    async fn a_fenced_resend_after_a_lost_send_reports_the_outcome_unknown() {
        let writer = FakeWriter::default();
        {
            let mut receipts = writer.0.lock().unwrap();
            receipts.hold_next = true;
            receipts.repeat = Some(Anomaly::from_code(Kind::Conflict(ConflictKind::Fenced).code(), "another epoch holds the database"));
        }
        let ended = commit(&writer, FirstAttempt::None, Some(Duration::from_millis(50))).await.err().unwrap();
        assert_eq!(ended.kind, Kind::Interrupted(InterruptedKind::CompletionUnknown));
        assert_eq!(ended.effect(), OutcomeEffect::MayHaveApplied);
    }

    #[tokio::test]
    async fn a_terminal_refusal_after_a_lost_send_keeps_its_reason_and_reports_the_outcome_unknown() {
        let writer = FakeWriter::default();
        {
            let mut receipts = writer.0.lock().unwrap();
            receipts.hold_next = true;
            receipts.scripted = [Anomaly::from_code(Kind::Busy(BusyKind::ErasureBehind).code(), "erasure behind")].into();
        }
        let ended = commit(&writer, FirstAttempt::None, None).await.err().unwrap();
        assert_eq!(ended.kind, Kind::Busy(BusyKind::ErasureBehind));
        assert!(ended.prior_use_unknown());
        assert_eq!(ended.effect(), OutcomeEffect::MayHaveApplied);
        assert_eq!(ended.retry(), Retry::ResolveFirst);
    }

    #[tokio::test]
    async fn a_read_conflict_after_a_lost_send_reports_the_outcome_unknown() {
        let writer = FakeWriter::default();
        {
            let mut receipts = writer.0.lock().unwrap();
            receipts.decisions = [Outcome::Otherwise { failed: vec![0] }].into();
            receipts.hold_next = true;
        }
        let read = FirstAttempt::Read(ClaimedWrite { ops: ResolvedEffects::from((Vec::new(), Vec::new())), claim: Claim::from_bytes(vec![1]), visibility: DecisionScope::unrestricted() });
        let ended = commit(&writer, read, None).await.err().unwrap();
        assert_eq!(ended.kind, Kind::Conflict(ConflictKind::SerializationFailure));
        assert_eq!(ended.effect(), OutcomeEffect::MayHaveApplied, "the unrecorded conflict says nothing about the held send");
    }

    #[tokio::test]
    async fn an_unrecorded_claim_conflict_after_a_lost_send_then_an_overload_reports_the_outcome_unknown() {
        let writer = FakeWriter::default();
        {
            let mut receipts = writer.0.lock().unwrap();
            receipts.decisions = [Outcome::Otherwise { failed: vec![0] }].into();
            receipts.hold_next = true;
            receipts.undecided = Some(overloaded());
        }
        let mut resolutions = Resolutions::default();
        let mut submitting = Submitting::new(client_key(), now(), Some(Duration::from_millis(80)), clocks().monotonic.now());
        let ended = complete_write(&writer, &mut submitting, &ALICE, [9; 32], None, FirstAttempt::None, &mut resolutions, clocks(), &InteractiveConflicts::default(), &MemoryBudget::new(1 << 20), &CancellationToken::new())
            .await.err().unwrap().into_anomaly();
        assert_eq!(resolutions.0, 2, "the conflict re-resolved the unread transaction under the same key");
        assert_eq!(ended.kind, Kind::Interrupted(InterruptedKind::CompletionUnknown));
        assert_eq!(ended.effect(), OutcomeEffect::MayHaveApplied, "the held first send may still be decided");
    }

    #[tokio::test]
    async fn withdrawal_and_equivocation_stop_without_settling_a_prior_held_send() {
        for kind in [InterruptedKind::Withdrawn, InterruptedKind::Equivocated] {
            for held in [false, true] {
                let writer = FakeWriter::default();
                {
                    let mut state = writer.0.lock().unwrap();
                    state.hold_next = held;
                    state.scripted.push_back(Anomaly::from_code(Kind::Interrupted(kind).code(), "writer stopped"));
                    state.decisions.push_back(Outcome::Then);
                }
                let ended = commit(&writer, FirstAttempt::None, None).await.err().unwrap();
                assert_eq!(ended.kind, Kind::Interrupted(kind));
                assert_eq!(ended.effect(), if held || kind == InterruptedKind::Equivocated {
                    OutcomeEffect::MayHaveApplied
                } else {
                    OutcomeEffect::NotApplied
                });
                assert_eq!(writer.0.lock().unwrap().applied, 0);
            }
        }
    }

    #[tokio::test]
    async fn cancellation_reported_by_the_writer_cannot_prove_no_handoff() {
        let writer = FakeWriter::default();
        {
            let mut state = writer.0.lock().unwrap();
            state.cancel_after_handoff = true;
            state.decisions.push_back(Outcome::Then);
        }
        let ended = commit(&writer, FirstAttempt::None, None).await.err().unwrap();
        assert_eq!(ended.kind, Kind::Interrupted(InterruptedKind::CompletionUnknown));
        let held = writer.0.lock().unwrap().held.pop().unwrap();
        let late = writer.transact(held, &CancellationToken::new()).await.unwrap();
        assert_eq!(late.key, client_key().ledger_key());
        assert_eq!(late.outcome, Outcome::Then);
    }

    #[tokio::test]
    async fn unresolved_prior_use_precedes_conflict_and_retry_classification() {
        for reason in [Anomaly::from_code(KEY_CONFLICT, "comparison unavailable"), overloaded(),
            Anomaly::from_code(Kind::Unavailable(rtdb_value::error::UnavailableKind::PeerIo).code(), "lookup lost")]
        {
            let writer = FakeWriter::default();
            let code = reason.code.clone();
            {
                let mut state = writer.0.lock().unwrap();
                state.scripted.push_back(reason.with_prior_use_unknown());
                state.decisions.push_back(Outcome::Then);
            }
            let error = commit(&writer, FirstAttempt::None, None).await.err().unwrap();
            assert_eq!(error.code, code);
            assert_eq!(error.retry(), Retry::ResolveFirst);
            let state = writer.0.lock().unwrap();
            assert_eq!(state.applied, 0);
            assert_eq!(state.anchors.len(), 1);
        }
    }

    #[tokio::test]
    async fn an_unavailable_reply_puts_its_send_in_doubt() {
        let writer = FakeWriter::default();
        {
            let mut receipts = writer.0.lock().unwrap();
            receipts.scripted = [Anomaly::from_code(Kind::Unavailable(rtdb_value::error::UnavailableKind::PeerIo).code(), "peer io")].into();
            receipts.repeat = Some(overloaded());
        }
        let ended = commit(&writer, FirstAttempt::None, Some(Duration::from_millis(50))).await.err().unwrap();
        assert_eq!(ended.kind, Kind::Interrupted(InterruptedKind::CompletionUnknown));
        assert_eq!(ended.effect(), OutcomeEffect::MayHaveApplied);
    }

    #[tokio::test]
    async fn a_recorded_receipt_after_a_lost_send_and_an_overload_answers_the_write() {
        let writer = FakeWriter::default();
        {
            let mut receipts = writer.0.lock().unwrap();
            receipts.decisions = [Outcome::Then].into();
            receipts.hold_next = true;
            receipts.scripted = [overloaded()].into();
        }
        let answered = commit(&writer, FirstAttempt::None, None).await.unwrap();
        assert!(matches!(answered, TransactionResult::Committed { .. }));
        assert_eq!(writer.0.lock().unwrap().applied, 1);
    }

    #[tokio::test]
    async fn a_refusal_before_any_lost_send_keeps_its_not_applied_effect() {
        let writer = FakeWriter::default();
        writer.0.lock().unwrap().scripted = [Anomaly::from_code(Kind::Busy(BusyKind::ErasureBehind).code(), "erasure behind")].into();
        let ended = commit(&writer, FirstAttempt::None, None).await.err().unwrap();
        assert!(!ended.prior_use_unknown());
        assert_eq!(ended.effect(), OutcomeEffect::NotApplied);
    }

    #[tokio::test]
    async fn a_reply_that_may_have_applied_is_never_told_as_a_refusal() {
        for kind in [Kind::Fault(FaultKind::Internal), Kind::Interrupted(InterruptedKind::Equivocated),
            Kind::Conflict(ConflictKind::RetryHistoryLost)]
        {
            let writer = FakeWriter::default();
            {
                let mut state = writer.0.lock().unwrap();
                state.scripted.push_back(Anomaly::from_code(kind.code(), "the writer stopped"));
                state.decisions.push_back(Outcome::Then);
            }
            let ended = commit(&writer, FirstAttempt::None, None).await.err().unwrap();
            assert_eq!(ended.kind, kind);
            assert!(ended.prior_use_unknown());
            assert_eq!(ended.retry(), Retry::ResolveFirst);
            assert_eq!(writer.0.lock().unwrap().applied, 0, "nothing is sent again");
        }
    }

    #[tokio::test]
    async fn a_client_never_reads_that_a_retention_hold_refused_its_write() {
        let hold = || Anomaly::from_code(Kind::Conflict(ConflictKind::HoldGated).code(), "A family legal-hold fence blocks the commit");
        let fence = || Anomaly::from_code(Kind::Busy(BusyKind::ErasureFenced).code(), "A family legal-hold fence blocks the operation")
            .with_context("cause", "legal-hold".into());
        for (reply, held, code) in [
            (hold(), false, crate::txn::COMMIT_REFUSED),
            (hold(), true, crate::txn::COMMIT_COMPLETION_UNKNOWN),
            (hold().with_prior_use_unknown(), false, crate::txn::COMMIT_COMPLETION_UNKNOWN),
            (fence().with_prior_use_unknown(), false, crate::txn::COMMIT_COMPLETION_UNKNOWN),
        ] {
            let writer = FakeWriter::default();
            {
                let mut state = writer.0.lock().unwrap();
                state.hold_next = held;
                state.scripted.push_back(reply);
            }
            let ended = commit(&writer, FirstAttempt::None, None).await.err().unwrap();
            assert_eq!(ended.code, code);
            assert!(ended.context.is_empty());
            assert!(!format!("{ended:?}").to_lowercase().contains("hold"));
        }
    }

    #[test]
    fn a_withheld_error_keeps_its_fate() {
        for fate in [Fate::Refused, Fate::Transient, Fate::Unknown { recourse: Recourse::Resolve }] {
            assert_eq!(withheld(fate).fate(), fate);
        }
    }
}
