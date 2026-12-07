use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use rtdb_budget::memory::MemoryBudget;
use rtdb_tx::transaction_api::submission::{BOUNDED_RETRY_METADATA_KEY, SubmitOptions};
use rtdb_tx::transaction_result::{RetainedAnomaly, TransactionResult};
use rtdb_cell::database_handle::transaction::OrderedReceipt;
use rtdb_cell::database_handle::transaction::{OrderedTransaction, ResolvedEffects};
use rtdb_tx::transaction_api::settlement::Outcome;
use {rtdb_value::{error::{Anomaly, AnomalyCategory, AnomalyKind, Result}, id::Place, position::{TransactionKey, TxId}, value::Value}, rtdb_keys::claims::Claim};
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

/// How many attempts a write its client did not read inside is decided in: each one after a decided conflict is
/// resolved again at a fresh read. Its client saw nothing of the earlier read, so a fresh resolution is the serial
/// execution it asked for.
const ATTEMPTS: u32 = 16;

/// How often an attempt whose outcome its writer left unknown is sent again under its own key before the client is
/// answered that the outcome is unknown.
const UNKNOWN_RESENDS: u32 = 3;

const RESEND_PAUSE: Duration = Duration::from_millis(50);

/// The writer's refusal of a key it already decided for a request with another fingerprint.
const DECIDED_KEY: &str = "rtdb/idempotency-key";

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

/// Has `writer` decide the write's attempts in order, from `first` or a fresh resolution, answering the first that
/// settles anything but a conflict; returns it with the attempt's key. A new attempt key is used only after a
/// decided conflict on the one before.
///
/// A write its client keyed walks its attempts' receipts first: an attempt the writer decided as a conflict is passed
/// over, and the first one it decided otherwise, or not at all, is where submission resumes. A retry after an unknown
/// outcome or a crash so takes the keys its first try took, and applies nothing twice.
///
/// A receipt lives at its attempt's anchor place (SHARD-v1 §7): an attempt's receipt is looked up at the place the
/// latest resolution anchored the write at, `Home` before any. One a lookup misses there is still found when the
/// attempt is sent again under its key, as the shard writer owning its place answers a decided key from its receipt.
async fn decide(
    writer: &dyn Writer, retry: &RetryKey, fingerprint: [u8; 32], mut first: FirstAttempt, fresh: &mut dyn ResolveAttempt,
    memory: &Arc<MemoryBudget>, cancellation: &CancellationToken,
) -> Result<(Vec<u8>, Decided)> {
    let read = matches!(first, FirstAttempt::Read(_));
    let mut anchor = match &first {
        FirstAttempt::Read(resolved) | FirstAttempt::Unread(resolved) => resolved.ops.anchor(),
        FirstAttempt::None => Place::Home,
    };
    for attempt in 0..ATTEMPTS {
        let key = retry.attempt(attempt);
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
                // A decided attempt is the answer even where its operations no longer resolve.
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
        Err(error) if matches!(error.category, AnomalyCategory::NotFound | AnomalyCategory::Busy) => Ok(None),
        Err(error) => Err(error),
    }
}

/// Has `writer` decide `request`, sending it again under the same key while the writer leaves its outcome unknown;
/// `None` where the writer decided the key for another fingerprint.
async fn send(writer: &dyn Writer, request: OrderedTransaction, cancellation: &CancellationToken) -> Result<Option<OrderedReceipt>> {
    let mut resends = 0;
    loop {
        match writer.transact(request.clone(), cancellation).await {
            Ok(receipt) => return Ok(Some(receipt)),
            Err(error) if error.code == DECIDED_KEY => return Ok(None),
            Err(error) if unknown(&error, cancellation) && resends < UNKNOWN_RESENDS => {
                resends += 1;
                cancellation.run_until_cancelled(tokio::time::sleep(RESEND_PAUSE * resends)).await.ok_or(error)?;
            }
            Err(error) => return Err(error),
        }
    }
}

/// Whether the writer may have decided the request that drew `error`: a write its log left in doubt, as a
/// post-send fence or an unavailable log does, rather than this caller's own cancellation.
fn unknown(error: &Anomaly, cancellation: &CancellationToken) -> bool {
    error.category == AnomalyCategory::Interrupted && !cancellation.is_cancelled()
}

/// The idempotency key a write's metadata carries, which its client resends to retry it.
fn client_key(options: &SubmitOptions) -> Result<Option<String>> {
    let Some(Value::Struct(fields)) = options.user_metadata.as_ref().map(|metadata| metadata.value()) else { return Ok(None) };
    if fields.contains_key(BOUNDED_RETRY_METADATA_KEY) {
        return Err(Anomaly::unsupported("rtdb.multi/bounded-retry", "A database's writer keys a retry by its idempotency key"));
    }
    Ok(match fields.get("idempotency_key") {
        Some(Value::Utf8(key)) => Some(key.clone()),
        _ => None,
    })
}

/// The receipt keys of one write's attempts, scoped to its user, from its client's idempotency key or, without one,
/// from a key of its own, which no resend can name.
pub struct RetryKey {
    seed: [u8; 32],
    /// Whether a resend names the same keys, so that an earlier try may already have decided some.
    resumable: bool,
}

impl RetryKey {
    pub fn from_options(options: &SubmitOptions) -> Result<Self> {
        Ok(Self::new(options.user.as_deref(), &client_key(options)?))
    }

    fn new(user: Option<&str>, client: &Option<String>) -> Self {
        let mut hash = Sha256::new();
        hash.update(b"rtdb.multi/session-write/v1\0");
        for part in [user.unwrap_or_default().as_bytes(), client.as_deref().unwrap_or_default().as_bytes()] {
            hash.update((part.len() as u64).to_be_bytes());
            hash.update(part);
        }
        if client.is_none() { hash.update(uuid::Uuid::new_v4().as_bytes()); }
        Self { seed: hash.finalize().into(), resumable: client.is_some() }
    }

    fn attempt(&self, attempt: u32) -> Vec<u8> {
        let mut hash = Sha256::new();
        hash.update(self.seed);
        hash.update(attempt.to_be_bytes());
        hash.finalize().to_vec()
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
    use rtdb_value::timestamp::Timestamp;

    #[test]
    fn a_retried_write_keys_its_attempts_as_its_first_try_did_and_another_user_or_key_does_not() {
        let key = Some("order-7".to_owned());
        let first = RetryKey::new(Some("alice"), &key);
        let retry = RetryKey::new(Some("alice"), &key);
        assert_eq!(first.attempt(0), retry.attempt(0));
        assert_eq!(first.attempt(3), retry.attempt(3));
        assert_ne!(first.attempt(0), first.attempt(1));
        assert_ne!(first.attempt(0), RetryKey::new(Some("bob"), &key).attempt(0));
        assert_ne!(first.attempt(0), RetryKey::new(Some("alice"), &Some("order-8".into())).attempt(0));
        assert_ne!(RetryKey::new(Some("alice"), &None).attempt(0), RetryKey::new(Some("alice"), &None).attempt(0));
        assert_eq!(first.attempt(0).len(), 32);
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
        Anomaly::new(AnomalyCategory::Interrupted, "rtdb/log-unavailable", "The write outcome is unknown")
    }

    #[async_trait]
    impl Writer for FakeWriter {
        async fn transact(&self, request: OrderedTransaction, _: &CancellationToken) -> Result<OrderedReceipt> {
            let request = request.into_kernel_request();
            let mut writer = self.0.lock().unwrap();
            if writer.down { return Err(unknown_outcome()); }
            let fingerprint = request.request_digest.unwrap();
            if let Some((decided, receipt)) = writer.decided.get(&request.key) {
                if *decided != fingerprint { return Err(Anomaly::new(AnomalyCategory::Conflict, DECIDED_KEY, "taken")); }
                let mut replay = receipt.clone();
                replay.replayed = true;
                return Ok(replay);
            }
            let outcome = writer.decisions.pop_front().unwrap();
            let applies = outcome == Outcome::Then;
            let receipt: OrderedReceipt = rtdb_tx::transact::Receipt {
                key: request.key.clone(), basis: rtdb_value::coord::Cut::new([1; 16], writer.decided.len() as u64 + 1),
                system_time: Timestamp(1), outcome, replayed: false, erasure: None, decision_clock: None, adapter: None, not_after: None,
            }.into();
            writer.decided.insert(request.key, (fingerprint, receipt.clone()));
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
            Ok(ClaimedWrite { ops: ResolvedEffects::from(Vec::new()).anchored_at(self.0), claim: Claim::from_bytes(vec![1]) })
        }
    }

    #[tokio::test]
    async fn a_taken_key_s_original_is_read_at_the_place_its_attempt_was_anchored() {
        const AT: Place = Place::At([0x50, 0, 0, 0]);
        let writer = FakeWriter::default();
        writer.0.lock().unwrap().decisions = [Outcome::Then].into();
        let retry = RetryKey::new(Some("alice"), &Some("order-7".into()));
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
        let read = FirstAttempt::Unread(ClaimedWrite { ops: ResolvedEffects::from(Vec::new()).anchored_at(AT), claim: Claim::from_bytes(vec![1]) });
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
            Ok(ClaimedWrite { ops: Vec::new().into(), claim: Claim::from_bytes(vec![1]) })
        }
    }

    async fn run(writer: &FakeWriter, resolutions: &mut Resolutions) -> Result<(Vec<u8>, Decided)> {
        let retry = RetryKey::new(Some("alice"), &Some("order-7".into()));
        decide(writer, &retry, [9; 32], FirstAttempt::None, resolutions, &MemoryBudget::new(1 << 20), &CancellationToken::new()).await
    }

    #[tokio::test]
    async fn a_client_retry_after_the_node_crashed_mid_loop_is_answered_the_applied_attempt_and_applies_nothing_again() {
        let writer = FakeWriter::default();
        {
            let mut receipts = writer.0.lock().unwrap();
            receipts.decisions = [Outcome::Otherwise { failed: vec![0] }, Outcome::Then].into();
            receipts.down_after_applying = true;
        }
        let unanswered = run(&writer, &mut Resolutions::default()).await.err().unwrap();
        assert_eq!(unanswered.category, AnomalyCategory::Interrupted, "the first try ends without an answer");
        writer.0.lock().unwrap().down = false;

        let mut resolutions = Resolutions::default();
        let (key, Decided::Receipt(answer)) = run(&writer, &mut resolutions).await.unwrap() else { panic!("the retry is answered a receipt") };
        let retry = RetryKey::new(Some("alice"), &Some("order-7".into()));
        assert_eq!(key, retry.attempt(1), "the retry passes the decided conflict and answers from the attempt that applied");
        assert_eq!((answer.outcome, answer.replayed), (Outcome::Then, true));
        assert_eq!(answer.basis, writer.0.lock().unwrap().decided[&retry.attempt(1)].1.basis);
        assert_eq!(writer.0.lock().unwrap().applied, 1, "nothing is applied twice");
        assert!(writer.0.lock().unwrap().decisions.is_empty(), "the retry decides nothing new");
        assert_eq!(resolutions.0, 1, "only the attempt it resumes at is resolved again");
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
            tokio::time::sleep(RESEND_PAUSE / 2).await;
            writer.0.lock().unwrap().down = false;
        };
        let mut resolutions = Resolutions::default();
        let (decided, ()) = tokio::join!(run(&writer, &mut resolutions), recover);
        let (key, Decided::Receipt(answer)) = decided.unwrap() else { panic!("the write is answered a receipt") };
        let client_key = Some("order-7".into());
        assert_eq!(key, RetryKey::new(Some("alice"), &client_key).attempt(0), "no new attempt key is started");
        assert_eq!((answer.outcome, answer.replayed), (Outcome::Then, true));
        assert_eq!(writer.0.lock().unwrap().applied, 1);
    }

    #[tokio::test]
    async fn a_conflict_on_a_transaction_its_client_read_is_refused_40001_at_once_and_counted() {
        let writer = FakeWriter::default();
        writer.0.lock().unwrap().decisions = [Outcome::Otherwise { failed: vec![0] }].into();
        let before = conflicts::interactive();
        let mut resolutions = Resolutions::default();
        let read = FirstAttempt::Read(ClaimedWrite { ops: Vec::new().into(), claim: Claim::from_bytes(vec![1]) });
        let retry = RetryKey::new(Some("alice"), &None);
        let refused = decide(&writer, &retry, [9; 32], read, &mut resolutions, &MemoryBudget::new(1 << 20), &CancellationToken::new()).await.err().unwrap();
        assert_eq!(refused.code, "rtdb/serialization-failure");
        assert_eq!(refused.typed_kind(), &rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::SerializationFailure));
        assert_eq!(resolutions.0, 0, "the transaction is not resolved again");
        assert!(conflicts::interactive() > before);
    }

    #[tokio::test]
    async fn another_write_under_a_decided_key_is_refused_rather_than_answered() {
        let writer = FakeWriter::default();
        writer.0.lock().unwrap().decisions = [Outcome::Then].into();
        run(&writer, &mut Resolutions::default()).await.unwrap();
        let retry = RetryKey::new(Some("alice"), &Some("order-7".into()));
        let other = decide(&writer, &retry, [8; 32], FirstAttempt::None, &mut Resolutions::default(), &MemoryBudget::new(1 << 20), &CancellationToken::new()).await;
        assert!(matches!(other, Ok((_, Decided::TakenKey(Place::Home)))));
    }
}
