use std::sync::Arc;

use async_trait::async_trait;
use rtdb_budget::memory::MemoryBudget;
use rtdb_tx::transaction_api::submission::SubmitOptions;
use rtdb_tx::transaction_result::{RetainedAnomaly, TransactionResult};
use rtdb_cell::database_handle::transaction::OrderedReceipt;
use rtdb_cell::database_handle::transaction::{OrderedTransaction, ResolvedEffects};
use rtdb_tx::transaction_api::settlement::Outcome;
use {
    rtdb_value::{
        error::{Anomaly, AnomalyCategory, Code, ConflictKind, InterruptedKind, Kind, Result},
        id::Place,
        position::{TransactionKey, TxId},
    },
    rtdb_keys::claims::Claim,
};
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

/// Transactions submitted to the attachment's database, and their receipts.
#[async_trait]
pub trait Writer: Send + Sync {
    async fn transact(&self, request: OrderedTransaction, cancellation: &CancellationToken) -> Result<OrderedReceipt>;

    async fn tx_status(&self, key: &[u8], cancellation: &CancellationToken) -> Result<OrderedReceipt>;

    /// The receipt under `key` its request anchored at `anchor`, which lives at that place (SHARD-v1 §7): across shards
    /// the writer reads it at the shard owning the place. A writer of one shard reads a receipt anchored at `Home` only.
    async fn tx_status_at(&self, key: &[u8], anchor: Place, cancellation: &CancellationToken) -> Result<OrderedReceipt> {
        if !anchor.is_home() {
            return Err(Anomaly::unsupported("rtdb.place/anchor-unsupported", "This writer reads receipts anchored at Home only"));
        }
        self.tx_status(key, cancellation).await
    }
}

/// Maximum number of claim-conflict re-resolutions for an unread transaction under the same key.
const MAX_UNREAD_RE_RESOLUTIONS: u32 = 16;

/// An attempt's resolution, keyed when it is sent.
pub struct ClaimedWrite {
    pub ops: ResolvedEffects,
    pub claim: Claim,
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

pub async fn complete_write(
    writer: &dyn Writer, retry: &RetryKey, fingerprint: [u8; 32], first: FirstAttempt,
    fresh: &mut dyn ResolveAttempt, memory: &Arc<MemoryBudget>, cancellation: &CancellationToken,
) -> Result<TransactionResult> {
    let (key, decided) = decide(writer, retry, fingerprint, first, fresh, memory, cancellation).await?;
    match decided {
        Decided::TakenKey(anchor) => {
            let original = writer.tx_status_at(&key, anchor, cancellation).await?;
            let error = Anomaly::new(AnomalyCategory::Conflict, "rtdb/idempotency-conflict",
                "The idempotency key names a different transaction");
            Ok(TransactionResult::Aborted { tx_key: tx_key(&original)?, error: Some(RetainedAnomaly::new(error, memory)?) })
        }
        Decided::Receipt(receipt) => match receipt.outcome {
            Outcome::Then => Ok(TransactionResult::Committed { tx_key: tx_key(&receipt)? }),
            Outcome::Refused { ref error } => {
                let error = RetainedAnomaly::new(error.clone(), memory)?;
                Ok(TransactionResult::Aborted { tx_key: tx_key(&receipt)?, error: Some(error) })
            }
            ref outcome => Err(Anomaly::fault("rtdb.multi/session-outcome", format!("A session write settled {outcome:?}"))),
        },
    }
}

/// How a write's attempts ended: the writer's receipt for one, or the key of one it decided for other operations,
/// with the place the attempt was anchored at, where that decision's receipt lives.
enum Decided {
    Receipt(OrderedReceipt),
    TakenKey(Place),
}

/// Has `writer` decide the write under its single logical key (`retry.wire_key()`),
/// re-resolving unread claim conflicts under the same key and resubmitting non-deciding
/// replies through [`send`] (Pass N §3.1, N-2, N-6: one key per logical transaction,
/// no attempt keys).
async fn decide(
    writer: &dyn Writer, retry: &RetryKey, fingerprint: [u8; 32], mut first: FirstAttempt, fresh: &mut dyn ResolveAttempt,
    memory: &Arc<MemoryBudget>, cancellation: &CancellationToken,
) -> Result<(Vec<u8>, Decided)> {
    let read = matches!(first, FirstAttempt::Read(_));
    let key = retry.wire_key();
    let mut anchor = match &first {
        FirstAttempt::Read(resolved) | FirstAttempt::Unread(resolved) => resolved.ops.anchor(),
        FirstAttempt::None => Place::Home,
    };
    for _ in 0..MAX_UNREAD_RE_RESOLUTIONS {
        let recorded = if retry.resumable { recorded(writer, &key, anchor, cancellation).await? } else { None };
        if recorded.as_ref().is_some_and(|receipt| matches!(receipt.outcome, Outcome::Otherwise { .. })) {
            if read { return Err(read_conflict()); }
            first = FirstAttempt::None;
            continue;
        }
        let resolved = match std::mem::replace(&mut first, FirstAttempt::None) {
            FirstAttempt::Read(resolved) | FirstAttempt::Unread(resolved) => resolved,
            FirstAttempt::None => match fresh.resolve().await {
                Ok(resolved) => resolved,
                // A decided receipt is the answer even where its operations no longer resolve.
                Err(error) => return recorded.map(|receipt| (key, Decided::Receipt(receipt))).ok_or(error),
            },
        };
        anchor = resolved.ops.anchor();
        let request = resolved.ops.guarded(key.clone(), resolved.claim, fingerprint, memory)?;
        match send(writer, request, cancellation).await? {
            None => return Ok((key, Decided::TakenKey(anchor))),
            Some(receipt) if matches!(receipt.outcome, Outcome::Otherwise { .. }) => {
                if read { return Err(read_conflict()); }
            }
            Some(receipt) => return Ok((key, Decided::Receipt(receipt))),
        }
    }
    Err(serialization_failure())
}

/// The receipt `writer` holds for `key` at `anchor`; none for a key it has not decided there, or is still deciding.
async fn recorded(writer: &dyn Writer, key: &[u8], anchor: Place, cancellation: &CancellationToken) -> Result<Option<OrderedReceipt>> {
    match writer.tx_status_at(key, anchor, cancellation).await {
        Ok(receipt) => Ok(Some(receipt)),
        Err(error) if matches!(error.category(), AnomalyCategory::NotFound | AnomalyCategory::Busy) => Ok(None),
        Err(error) => Err(error),
    }
}

/// Submits `request` under its single key, resubmitting non-deciding replies and in-doubt sends
/// under the same key while `cancellation` is live and honoring any diagnosed `retry_after`.
/// Returns `None` when the writer reports `Kind::Conflict(ConflictKind::KeyConflict)`.
async fn send(writer: &dyn Writer, request: OrderedTransaction, cancellation: &CancellationToken) -> Result<Option<OrderedReceipt>> {
    let mut standing = crate::txn::Standing::Clean;
    let mut retries = 0u32;
    loop {
        if cancellation.is_cancelled() {
            return Err(match standing {
                crate::txn::Standing::Clean => Anomaly::from_code(
                    Code::new("rtdb.session/cancelled", Kind::Interrupted(InterruptedKind::Cancelled)),
                    "Transaction submission cancelled",
                ),
                crate::txn::Standing::InDoubt => Anomaly::from_code(
                    Code::new("rtdb.session/completion-unknown", Kind::Interrupted(InterruptedKind::CompletionUnknown)),
                    "Transaction submission cancelled while a send was in flight",
                ),
            });
        }
        match writer.transact(request.clone(), cancellation).await {
            Ok(receipt) => return Ok(Some(receipt)),
            Err(error) if matches!(error.kind, Kind::Conflict(ConflictKind::KeyConflict)) => return Ok(None),
            Err(error) if is_in_doubt(&error, cancellation) => {
                standing = crate::txn::Standing::InDoubt;
                if retries >= 3 {
                    return Err(Anomaly::from_code(
                        Code::new("rtdb.session/completion-unknown", Kind::Interrupted(InterruptedKind::CompletionUnknown)),
                        error.message.unwrap_or_else(|| "Transaction completion outcome is unknown".into()),
                    ));
                }
                retries += 1;
                let pause = error.retry_after().unwrap_or_else(|| std::time::Duration::from_millis(10 * u64::from(retries)));
                if cancellation.run_until_cancelled(tokio::time::sleep(pause)).await.is_none() {
                    return Err(Anomaly::from_code(
                        Code::new("rtdb.session/completion-unknown", Kind::Interrupted(InterruptedKind::CompletionUnknown)),
                        "Transaction submission cancelled while a send was in flight",
                    ));
                }
            }
            Err(error) if matches!(error.retry(), rtdb_value::error::Retry::Later | rtdb_value::error::Retry::Now) && retries < 3 => {
                standing = crate::txn::Standing::Clean;
                retries += 1;
                let pause = error.retry_after().unwrap_or_else(|| std::time::Duration::from_millis(10 * u64::from(retries)));
                if cancellation.run_until_cancelled(tokio::time::sleep(pause)).await.is_none() {
                    return Err(Anomaly::from_code(
                        Code::new("rtdb.session/cancelled", Kind::Interrupted(InterruptedKind::Cancelled)),
                        "Transaction submission cancelled",
                    ));
                }
            }
            Err(error) => return Err(error),
        }
    }
}

/// Whether the writer may have decided the request that drew `error`.
fn is_in_doubt(error: &Anomaly, cancellation: &CancellationToken) -> bool {
    matches!(error.kind, Kind::Interrupted(InterruptedKind::CompletionUnknown))
        || (error.category() == AnomalyCategory::Interrupted && !cancellation.is_cancelled())
}

/// Single logical receipt key for one transaction, scoped to its principal (`Client` key or
/// session-minted 128-bit `Session` key). Never derives per-attempt keys (Pass N N-2, N-5).
pub struct RetryKey {
    wire_key: Vec<u8>,
    /// Whether a client key was supplied (resumable across client retries).
    resumable: bool,
}

impl RetryKey {
    pub fn from_options(options: &SubmitOptions) -> Result<Self> {
        Ok(Self::minted(options.user.as_deref()))
    }

    pub fn from_client_key(user: Option<&str>, client_nonce: &[u8]) -> Self {
        let mut hash = Sha256::new();
        hash.update(b"rtdb.session/retry-key/v1\0");
        for part in [user.unwrap_or_default().as_bytes(), client_nonce] {
            hash.update((part.len() as u64).to_be_bytes());
            hash.update(part);
        }
        Self { wire_key: hash.finalize().to_vec(), resumable: true }
    }

    pub fn minted(user: Option<&str>) -> Self {
        let mut hash = Sha256::new();
        hash.update(b"rtdb.session/retry-key/v1\0");
        let u = user.unwrap_or_default().as_bytes();
        hash.update((u.len() as u64).to_be_bytes());
        hash.update(u);
        hash.update(uuid::Uuid::new_v4().as_bytes());
        Self { wire_key: hash.finalize().to_vec(), resumable: false }
    }

    pub fn wire_key(&self) -> Vec<u8> {
        self.wire_key.clone()
    }
}

fn tx_key(receipt: &OrderedReceipt) -> Result<TransactionKey> {
    let tx_id = i64::try_from(receipt.basis.position())
        .map_err(|_| Anomaly::fault("rtdb.multi/session-outcome", "A receipt's position exceeds a transaction id"))?;
    Ok(TransactionKey { tx_id: TxId(tx_id), system_time: receipt.system_time })
}

fn serialization_failure() -> Anomaly {
    Anomaly::from_code(
        rtdb_value::error::Code::new(
            "rtdb.session/serialization-failure",
            rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::SerializationFailure),
        ),
        "The database kept changing between the write's read and its decision",
    )
}

pub fn interactive_conflicts() -> u64 { conflicts::interactive() }

mod conflicts {
    use std::sync::atomic::{AtomicU64, Ordering};

    static INTERACTIVE_CONFLICTS: AtomicU64 = AtomicU64::new(0);

    pub fn interactive() -> u64 { INTERACTIVE_CONFLICTS.load(Ordering::Relaxed) }

    pub(super) fn record_interactive() { INTERACTIVE_CONFLICTS.fetch_add(1, Ordering::Relaxed); }
}

/// The database changed after a transaction read it: only its client can tell whether what it read still holds.
fn read_conflict() -> Anomaly {
    conflicts::record_interactive();
    Anomaly::from_code(
        rtdb_value::error::Code::new(
            "rtdb.session/serialization-failure",
            rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::SerializationFailure),
        ),
        "The database changed after the transaction read it",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::time::Duration;
    use rtdb_value::timestamp::Timestamp;

    const KEY_CONFLICT: Code = Code::new(
        "rtdb.tx/key-conflict",
        Kind::Conflict(ConflictKind::KeyConflict),
    );

    #[test]
    fn a_retried_write_uses_one_stable_key_per_principal_and_nonce_without_attempt_keys() {
        let first = RetryKey::from_client_key(Some("alice"), b"order-7");
        let retry = RetryKey::from_client_key(Some("alice"), b"order-7");
        assert_eq!(first.wire_key(), retry.wire_key());
        assert_ne!(first.wire_key(), RetryKey::from_client_key(Some("bob"), b"order-7").wire_key());
        assert_ne!(first.wire_key(), RetryKey::from_client_key(Some("alice"), b"order-8").wire_key());
        assert_ne!(RetryKey::minted(Some("alice")).wire_key(), RetryKey::minted(Some("alice")).wire_key());
        assert_eq!(first.wire_key().len(), 32);
    }

    /// A writer that decides each fresh key with the next of `decisions`, answers a decided key from its receipt, and
    /// leaves outcomes unknown while `down`.
    #[derive(Default)]
    struct Receipts {
        decided: BTreeMap<Vec<u8>, ([u8; 32], OrderedReceipt)>,
        decisions: std::collections::VecDeque<Outcome>,
        applied: usize,
        /// Goes down once it applies a write, before answering it.
        down_after_applying: bool,
        down: bool,
        /// The anchor of every receipt lookup, in order.
        anchors: Vec<Place>,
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
        async fn transact(&self, request: OrderedTransaction, _: &CancellationToken) -> Result<OrderedReceipt> {
            let request = request.into_kernel_request();
            let mut writer = self.0.lock().unwrap();
            if writer.down { return Err(unknown_outcome()); }
            let fingerprint = request.request_digest.unwrap();
            if let Some((decided, receipt)) = writer.decided.get(&request.key) {
                if *decided != fingerprint { return Err(Anomaly::from_code(KEY_CONFLICT, "taken")); }
                let mut replay = receipt.clone();
                replay.replayed = true;
                return Ok(replay);
            }
            let outcome = writer.decisions.pop_front().unwrap();
            let applies = outcome == Outcome::Then;
            let receipt: OrderedReceipt = rtdb_tx::transact::Receipt {
                key: request.key.clone(), basis: rtdb_value::coord::Cut::new([1; 16], writer.decided.len() as u64 + 1),
                system_time: Timestamp(1), outcome: outcome.clone(), replayed: false, erasure: None, adapter: None, not_after: None,
            }.into();
            if !matches!(outcome, Outcome::Otherwise { .. }) {
                writer.decided.insert(request.key, (fingerprint, receipt.clone()));
            }
            if applies {
                writer.applied += 1;
                if writer.down_after_applying { writer.down = true; return Err(unknown_outcome()); }
            }
            Ok(receipt)
        }

        async fn tx_status(&self, key: &[u8], _: &CancellationToken) -> Result<OrderedReceipt> {
            let writer = self.0.lock().unwrap();
            if writer.down { return Err(unknown_outcome()); }
            writer.decided.get(key).map(|(_, receipt)| {
                let mut replay = receipt.clone();
                replay.replayed = true;
                replay
            })
                .ok_or_else(|| Anomaly::new(AnomalyCategory::NotFound, "rtdb/unknown-transaction", "No outcome is recorded"))
        }

        async fn tx_status_at(&self, key: &[u8], anchor: Place, cancellation: &CancellationToken) -> Result<OrderedReceipt> {
            self.0.lock().unwrap().anchors.push(anchor);
            self.tx_status(key, cancellation).await
        }
    }

    /// Resolves every attempt to an empty write anchored at its place.
    struct AnchoredAt(Place);

    #[async_trait]
    impl ResolveAttempt for AnchoredAt {
        async fn resolve(&mut self) -> Result<ClaimedWrite> {
            Ok(ClaimedWrite { ops: ResolvedEffects::from((Vec::new(), Vec::new())).anchored_at(self.0), claim: Claim::from_bytes(vec![1]) })
        }
    }

    #[tokio::test]
    async fn a_taken_key_s_original_is_read_at_the_place_its_attempt_was_anchored() {
        const AT: Place = Place::At([0x50, 0, 0, 0]);
        let writer = FakeWriter::default();
        writer.0.lock().unwrap().decisions = [Outcome::Then].into();
        let retry = RetryKey::from_client_key(Some("alice"), b"order-7");
        let memory = MemoryBudget::new(1 << 20);
        let (_, first) = decide(&writer, &retry, [9; 32], FirstAttempt::None, &mut AnchoredAt(AT), &memory, &CancellationToken::new())
            .await.unwrap();
        assert!(matches!(first, Decided::Receipt(_)));
        assert_eq!(writer.0.lock().unwrap().anchors, vec![Place::Home], "before any resolution the write's anchor is unknown");

        let other = complete_write(&writer, &retry, [8; 32], FirstAttempt::None, &mut AnchoredAt(AT), &memory, &CancellationToken::new())
            .await.unwrap();
        assert!(matches!(other, TransactionResult::Aborted { .. }));
        assert_eq!(writer.0.lock().unwrap().anchors.last(), Some(&AT), "the decided key's receipt lives at its attempt's anchor");

        let before = writer.0.lock().unwrap().anchors.len();
        let read = FirstAttempt::Unread(ClaimedWrite { ops: ResolvedEffects::from((Vec::new(), Vec::new())).anchored_at(AT), claim: Claim::from_bytes(vec![1]) });
        complete_write(&writer, &retry, [9; 32], read, &mut AnchoredAt(AT), &memory, &CancellationToken::new()).await.unwrap();
        assert_eq!(writer.0.lock().unwrap().anchors[before], AT, "a first resolution's anchor is where its receipt is looked up first");
    }

    /// Resolves every attempt to the same empty write, counting them.
    #[derive(Default)]
    struct Resolutions(usize);

    #[async_trait]
    impl ResolveAttempt for Resolutions {
        async fn resolve(&mut self) -> Result<ClaimedWrite> {
            self.0 += 1;
            Ok(ClaimedWrite { ops: ResolvedEffects::from((Vec::new(), Vec::new())), claim: Claim::from_bytes(vec![1]) })
        }
    }

    async fn run(writer: &FakeWriter, resolutions: &mut Resolutions) -> Result<(Vec<u8>, Decided)> {
        let retry = RetryKey::from_client_key(Some("alice"), b"order-7");
        decide(writer, &retry, [9; 32], FirstAttempt::None, resolutions, &MemoryBudget::new(1 << 20), &CancellationToken::new()).await
    }

    #[tokio::test]
    async fn a_client_retry_after_the_node_crashed_mid_loop_is_answered_under_the_same_key_and_applies_nothing_again() {
        let writer = FakeWriter::default();
        {
            let mut receipts = writer.0.lock().unwrap();
            receipts.decisions = [Outcome::Otherwise { failed: vec![0] }, Outcome::Then].into();
            receipts.down_after_applying = true;
        }
        let unanswered = run(&writer, &mut Resolutions::default()).await.err().unwrap();
        assert_eq!(unanswered.kind, Kind::Interrupted(InterruptedKind::CompletionUnknown));
        writer.0.lock().unwrap().down = false;

        let mut resolutions = Resolutions::default();
        let (key, Decided::Receipt(answer)) = run(&writer, &mut resolutions).await.unwrap() else { panic!("the retry is answered a receipt") };
        let retry = RetryKey::from_client_key(Some("alice"), b"order-7");
        assert_eq!(key, retry.wire_key(), "one key per logical transaction is kept across conflicts and retries");
        assert_eq!((answer.outcome, answer.replayed), (Outcome::Then, true));
        assert_eq!(answer.basis, writer.0.lock().unwrap().decided[&retry.wire_key()].1.basis);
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
        assert_eq!(key, RetryKey::from_client_key(Some("alice"), b"order-7").wire_key());
        assert_eq!((answer.outcome, answer.replayed), (Outcome::Then, true));
        assert_eq!(writer.0.lock().unwrap().applied, 1);
    }

    #[tokio::test]
    async fn a_conflict_on_a_transaction_its_client_read_is_refused_40001_at_once_and_counted() {
        let writer = FakeWriter::default();
        writer.0.lock().unwrap().decisions = [Outcome::Otherwise { failed: vec![0] }].into();
        let before = conflicts::interactive();
        let mut resolutions = Resolutions::default();
        let read = FirstAttempt::Read(ClaimedWrite { ops: ResolvedEffects::from((Vec::new(), Vec::new())), claim: Claim::from_bytes(vec![1]) });
        let retry = RetryKey::minted(Some("alice"));
        let refused = decide(&writer, &retry, [9; 32], read, &mut resolutions, &MemoryBudget::new(1 << 20), &CancellationToken::new()).await.err().unwrap();
        assert_eq!(refused.code, "rtdb.session/serialization-failure");
        assert_eq!(refused.kind, Kind::Conflict(ConflictKind::SerializationFailure));
        assert_eq!(resolutions.0, 0, "the transaction is not resolved again");
        assert!(conflicts::interactive() > before);
    }

    #[tokio::test]
    async fn another_write_under_a_decided_key_is_refused_rather_than_answered() {
        let writer = FakeWriter::default();
        writer.0.lock().unwrap().decisions = [Outcome::Then].into();
        run(&writer, &mut Resolutions::default()).await.unwrap();
        let retry = RetryKey::from_client_key(Some("alice"), b"order-7");
        let other = decide(&writer, &retry, [8; 32], FirstAttempt::None, &mut Resolutions::default(), &MemoryBudget::new(1 << 20), &CancellationToken::new()).await;
        assert!(matches!(other, Ok((_, Decided::TakenKey(Place::Home)))));
    }
}
