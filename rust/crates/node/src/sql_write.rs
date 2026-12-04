//! A session's writes to a placed Multi database: resolved at one tracked read of it, then decided by its writer as one
//! `rtdb.v1.Transact` guarded by that read's claim, through the path a client's `Transact` takes.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Weak};
use std::time::Duration;

use async_trait::async_trait;
use rtdb_columnar::MemoryBudget;
use rtdb_fold::table_catalog::Admission;
use rtdb_tx::transact::{Guard, Op, Outcome, Receipt, Transact, Window, session_ops, unnamed_entities};
use rtdb_index_meta::CustodyGroupId;
use rtdb_resolve::{SqlResolve, WriterBatch};
use rtdb_sql::PreparedDml;
use rtdb_tx::ScheduledOperation;
use rtdb_tx::ScheduledWrite;
use rtdb_tx::{BOUNDED_RETRY_METADATA_KEY, RetainedAnomaly, SubmitOptions, TransactionResult, TxOp};
use rtdb_types::{Anomaly, AnomalyCategory, AnomalyKind, Result, TableRef, Timestamp, TransactionKey, TxId, Value, rtdb_v1::{At, Claim, ClaimEvidence}};
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

use rtdb_session::{QueryBasis, QueryCapture, TransactionCapture, TransactionWrite};

use crate::{Database, PlacedQueryCapture};
use crate::serving::{QuerySource, ServingDriver, Writer, claim_scope, cut::Reads};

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

/// A read-write transaction's writes, resolved as its statements run against the snapshot its first statement read,
/// with a claim over the reads from that snapshot. Its own reads see the writes so far ([`Self::read`]).
pub struct OpenWrite {
    attachment: Weak<Database>,
    groups: BTreeSet<CustodyGroupId>,
    batch: WriterBatch,
    read: bool,
}

impl OpenWrite {
    /// Opens a transaction at a linearizable read of `database`.
    pub(crate) async fn open(database: &Arc<Database>, options: SubmitOptions, now: Timestamp, cancellation: &CancellationToken) -> Result<Self> {
        let driver = database.serving_driver();
        let options = SubmitOptions { user_metadata: None, ..options };
        let (batch, groups) = open_batch(&database.resolve, driver, options, now, cancellation).await?;
        Ok(Self { attachment: Arc::downgrade(database), groups, batch, read: false })
    }

    pub(crate) async fn apply(&mut self, operation: ScheduledOperation<PreparedDml>) -> Result<()> { self.batch.apply(operation).await }

    /// The snapshot with the transaction's writes so far, for a read inside it; from then on a conflict at commit is
    /// the client's to retry.
    pub(crate) fn read(&mut self) -> Result<TransactionCapture<Database>> {
        self.read = true;
        self.capture()
    }

    /// [`Self::read`] for preparing a statement, which shows the client no rows.
    pub(crate) fn capture(&self) -> Result<TransactionCapture<Database>> {
        Ok(TransactionCapture {
            attachment: self.attachment.clone(),
            read: self.batch.read()?,
            inflight: rtdb_index_meta::erase_inflight::InflightBasis::of(self.batch.base()),
            groups: self.groups.clone(),
            current_time: self.batch.system_time()?,
            claim_reads: Arc::clone(self.batch.claim_reads()),
        })
    }

    /// The attempt this transaction resolved as its statements ran, for `database`'s writer to decide first.
    async fn first(self, database: &Arc<Database>, cancellation: &CancellationToken) -> Result<First> {
        if !self.attachment.upgrade().is_some_and(|attachment| Arc::ptr_eq(&attachment, database)) {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/transaction-attachment",
                "The database was attached again during the transaction"));
        }
        let read = self.read;
        let resolved = finish(database, self.batch, cancellation).await?;
        Ok(if read { First::Read(resolved) } else { First::Unread(resolved) })
    }
}

#[async_trait]
impl TransactionWrite<PlacedQueryCapture> for OpenWrite {
    type Operation = ScheduledOperation<PreparedDml>;

    async fn apply(&mut self, operation: ScheduledOperation<PreparedDml>) -> Result<()> {
        OpenWrite::apply(self, operation).await
    }

    fn read_basis(&mut self, timezone: String) -> Result<QueryBasis<PlacedQueryCapture>> {
        Ok(transaction_basis(self.read()?, timezone))
    }

    fn prepare_basis(&self, timezone: String) -> Result<QueryBasis<PlacedQueryCapture>> {
        Ok(transaction_basis(self.capture()?, timezone))
    }
}

fn transaction_basis(capture: TransactionCapture<Database>, timezone: String) -> QueryBasis<PlacedQueryCapture> {
    QueryBasis {
        snapshot: rtdb_types::TimeBasis::default(), current_time: capture.current_time.into(), capture: Some(PlacedQueryCapture(QueryCapture::Transaction(Arc::new(capture)))),
        resume_token: None, has_await_floor: false, snapshot_time: None, timezone,
    }
}
/// An attempt's resolution, keyed when it is sent.
struct Resolved {
    ops: Vec<Op>,
    claim: Claim,
}

/// What a write resolved before it was sent.
enum First {
    /// Nothing: every attempt resolves at a fresh read.
    None,
    /// The transaction's own resolution, which its client did not read: a conflict resolves it again.
    Unread(Resolved),
    /// The transaction's own resolution, which its client read: a conflict is the client's to retry.
    Read(Resolved),
}

/// Resolves `operations` against a linearizable read of `database`, or takes `open`'s resolution of them, and has its
/// writer decide them, again at a fresh read while the database changed in between and its client read nothing inside
/// the transaction.
/// Each attempt is keyed from the write's retry key and fingerprinted by the operations its client sent, so a client
/// resending them under the same idempotency key is answered the outcome of the attempt the writer decided rather
/// than applying them twice, and different operations under that key are refused.
pub(crate) async fn submit(
    database: &Arc<Database>, operations: Vec<ScheduledOperation<PreparedDml>>, options: SubmitOptions, open: Option<OpenWrite>,
    now: impl Fn() -> Timestamp + Send + Sync, cancellation: &CancellationToken,
) -> Result<TransactionResult> {
    let driver = database.serving_driver();
    let writer = driver.writer().ok_or_else(no_writer)?;
    let retry = RetryKey::new(options.user.as_deref(), &client_key(&options)?);
    let options = SubmitOptions { user_metadata: None, ..options };
    let operations: Vec<TxOp> = operations.into_iter().map(ScheduledOperation::into_operation).collect();
    let fingerprint = fingerprint(database, &operations, &options)?;
    let first = match open {
        Some(open) => open.first(database, cancellation).await?,
        None => First::None,
    };
    let memory = &database.memory;
    let mut fresh = FreshRead { database, driver, operations: &operations, options: &options, now: &now, cancellation };
    let (key, decided) = decide(writer, &retry, fingerprint, first, &mut fresh, memory, cancellation).await?;
    match decided {
        Decided::TakenKey => {
            let original = writer.tx_status(&key, cancellation).await?;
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

/// Resolves a fresh attempt.
#[async_trait]
trait Resolve: Send {
    async fn resolve(&mut self) -> Result<Resolved>;
}

struct FreshRead<'a, F> {
    database: &'a Arc<Database>,
    driver: &'a dyn ServingDriver,
    operations: &'a [TxOp],
    options: &'a SubmitOptions,
    now: &'a F,
    cancellation: &'a CancellationToken,
}

#[async_trait]
impl<F: Fn() -> Timestamp + Send + Sync> Resolve for FreshRead<'_, F> {
    async fn resolve(&mut self) -> Result<Resolved> {
        let (mut batch, _) = open_batch(&self.database.resolve, self.driver, self.options.clone(), (self.now)(), self.cancellation).await?;
        for operation in self.operations {
            batch.apply(ScheduledOperation::from(operation.clone())).await?;
        }
        finish(self.database, batch, self.cancellation).await
    }
}

/// How a write's attempts ended: the writer's receipt for one, or the key of one it decided for other operations.
enum Decided {
    Receipt(Receipt),
    TakenKey,
}

/// Has `writer` decide the write's attempts in order, from `first` or a fresh resolution, answering the first that
/// settles anything but a conflict; returns it with the attempt's key. A new attempt key is used only after a
/// decided conflict on the one before.
///
/// A write its client keyed walks its attempts' receipts first: an attempt the writer decided as a conflict is passed
/// over, and the first one it decided otherwise, or not at all, is where submission resumes. A retry after an unknown
/// outcome or a crash so takes the keys its first try took, and applies nothing twice.
async fn decide(
    writer: &dyn Writer, retry: &RetryKey, fingerprint: [u8; 32], mut first: First, fresh: &mut dyn Resolve,
    memory: &Arc<MemoryBudget>, cancellation: &CancellationToken,
) -> Result<(Vec<u8>, Decided)> {
    let read = matches!(first, First::Read(_));
    for attempt in 0..ATTEMPTS {
        let key = retry.attempt(attempt);
        let recorded = if retry.resumable { recorded(writer, &key, cancellation).await? } else { None };
        if recorded.as_ref().is_some_and(|receipt| matches!(receipt.outcome, Outcome::Otherwise { .. })) {
            if read { return Err(read_conflict()); }
            first = First::None;
            continue;
        }
        let resolved = match std::mem::replace(&mut first, First::None) {
            First::Read(resolved) | First::Unread(resolved) => resolved,
            First::None => match fresh.resolve().await {
                Ok(resolved) => resolved,
                // A decided attempt is the answer even where its operations no longer resolve.
                Err(error) => return recorded.map(|receipt| (key, Decided::Receipt(receipt))).ok_or(error),
            },
        };
        let request = request(key.clone(), resolved, fingerprint, memory)?;
        match send(writer, request, cancellation).await? {
            None => return Ok((key, Decided::TakenKey)),
            Some(receipt) if matches!(receipt.outcome, Outcome::Otherwise { .. }) => {
                if read { return Err(read_conflict()); }
            }
            Some(receipt) => return Ok((key, Decided::Receipt(receipt))),
        }
    }
    Err(serialization_failure())
}

/// The receipt `writer` holds for `key`; none for a key it has not decided, or is still deciding.
async fn recorded(writer: &dyn Writer, key: &[u8], cancellation: &CancellationToken) -> Result<Option<Receipt>> {
    match writer.tx_status(key, cancellation).await {
        Ok(receipt) => Ok(Some(receipt)),
        Err(error) if matches!(error.category, AnomalyCategory::NotFound | AnomalyCategory::Busy) => Ok(None),
        Err(error) => Err(error),
    }
}

/// Has `writer` decide `request`, sending it again under the same key while the writer leaves its outcome unknown;
/// `None` where the writer decided the key for another fingerprint.
async fn send(writer: &dyn Writer, request: Transact, cancellation: &CancellationToken) -> Result<Option<Receipt>> {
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

fn request(key: Vec<u8>, resolved: Resolved, fingerprint: [u8; 32], memory: &Arc<MemoryBudget>) -> Result<Transact> {
    let mut request = Transact {
        key, require: Vec::new(), window: Window::default(), guards: vec![Guard::Unchanged(resolved.claim)], ops: resolved.ops,
        otherwise: Vec::new(), requires: Vec::new(), custody_request_digest: Some(fingerprint), request_memory: None,
    };
    let bytes = request.canonical_request()?.as_bytes().len();
    request.request_memory = Some(memory.reserve(bytes)?);
    Ok(request)
}

/// The digest of the operations as their client sent them, in the encoding a source log records them in.
fn fingerprint(database: &Database, operations: &[TxOp], options: &SubmitOptions) -> Result<[u8; 32]> {
    let source = rtdb_resolve::prepare_scheduled_submission(
        operations.iter().cloned().map(ScheduledOperation::from), options.clone(), database.name(),
        &database.memory, &rtdb_sql::PrepareOptions::default(),
    )?;
    Ok(Sha256::digest(source.encode()?.into_bytes()).into())
}

async fn open_batch(
    resolve: &Arc<SqlResolve>, driver: &dyn ServingDriver, options: SubmitOptions, now: Timestamp, cancellation: &CancellationToken,
) -> Result<(WriterBatch, BTreeSet<CustodyGroupId>)> {
    let view = driver.query(QuerySource::new(At::Linearizable, Reads::Unknown), false, now, cancellation).await?;
    if view.custody_scan.is_some() {
        return Err(Anomaly::unsupported("rtdb.multi/session-custody", "A session write cannot resolve against custody-sealed rows"));
    }
    Ok((WriterBatch::open(view.snapshot, now, options, Arc::clone(resolve))?, view.custody_groups))
}

/// The operations `batch` staged, with the ids of the entities it names by iid alone read from its base.
async fn finish(database: &Database, batch: WriterBatch, cancellation: &CancellationToken) -> Result<Resolved> {
    let base = batch.base().clone();
    let reads = Arc::clone(batch.claim_reads());
    let staged = batch.stage()?;
    let mut ids = BTreeMap::new();
    for (table, iids) in unnamed_entities(&staged)? {
        reads.record_iids(&table, &iids);
        let mut admission = Admission::read(&database.memory)?;
        let found = rtdb_index_reader::entities_ever(base.head(), &database.storage, &table, None, &iids, &mut admission).await?;
        ids.insert(table, found);
    }
    let meta = &base.head().meta;
    let index_tables: BTreeMap<&str, &TableRef> = meta.definitions().tables(meta.head().basis)
        .flat_map(|(table, definition)| definition.indexes.keys().chain(definition.ranked_indexes.keys()).map(move |name| (name.as_str(), table)))
        .collect();
    let ops = session_ops(&staged, &ids, |name| index_tables.get(name).map(|table| (*table).clone()))?;
    let evidence = ClaimEvidence {
        scope: claim_scope(base.cut().basis),
        footprint: reads.footprint(),
    };
    let authority = database.serving_driver().token_authority()
        .ok_or_else(|| Anomaly::fault("rtdb.multi/session-claim", "The serving driver has no claim authority"))?;
    let claim = cancellation.run_until_cancelled(authority.seal_claim(&evidence)).await
        .ok_or_else(|| Anomaly::new(AnomalyCategory::Interrupted, "rtdb/request-cancelled", "The request was cancelled"))??;
    Ok(Resolved { ops, claim })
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
struct RetryKey {
    seed: [u8; 32],
    /// Whether a resend names the same keys, so that an earlier try may already have decided some.
    resumable: bool,
}

impl RetryKey {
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

fn tx_key(receipt: &Receipt) -> Result<TransactionKey> {
    let tx_id = i64::try_from(receipt.basis.position())
        .map_err(|_| Anomaly::fault("rtdb.multi/session-outcome", "A receipt's position exceeds a transaction id"))?;
    Ok(TransactionKey { tx_id: TxId(tx_id), system_time: receipt.system_time })
}

fn serialization_failure() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb/serialization-failure", "The database kept changing between the write's read and its decision")
        .with_kind(AnomalyKind::OptimisticConflict)
        .with_context("sql-state", "40001".into())
}

/// Process-wide count of transactions refused at commit after their client read inside them, which `NodeMetrics`
/// exports as [`crate::metrics::INTERACTIVE_CONFLICTS`].
pub(crate) mod conflicts {
    use std::sync::atomic::{AtomicU64, Ordering};

    static INTERACTIVE_CONFLICTS: AtomicU64 = AtomicU64::new(0);

    pub(crate) fn interactive() -> u64 { INTERACTIVE_CONFLICTS.load(Ordering::Relaxed) }

    pub(super) fn record_interactive() { INTERACTIVE_CONFLICTS.fetch_add(1, Ordering::Relaxed); }
}

/// The database changed after a transaction read it: only its client can tell whether what it read still holds.
fn read_conflict() -> Anomaly {
    conflicts::record_interactive();
    Anomaly::new(AnomalyCategory::Conflict, "rtdb/serialization-failure", "The database changed after the transaction read it")
        .with_kind(AnomalyKind::OptimisticConflict)
        .with_context("sql-state", "40001".into())
}

fn no_writer() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb/no-writer", "The attachment has no writer").with_kind(AnomalyKind::NoWriter)
}

#[cfg(test)]
mod tests {
    use super::*;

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
        decided: BTreeMap<Vec<u8>, ([u8; 32], Receipt)>,
        decisions: std::collections::VecDeque<Outcome>,
        applied: usize,
        /// Goes down once it applies a write, before answering it.
        down_after_applying: bool,
        down: bool,
    }

    #[derive(Default)]
    struct FakeWriter(std::sync::Mutex<Receipts>);

    fn unknown_outcome() -> Anomaly {
        Anomaly::new(AnomalyCategory::Interrupted, "rtdb/log-unavailable", "The write outcome is unknown")
    }

    #[async_trait]
    impl Writer for FakeWriter {
        async fn transact(&self, request: Transact, _: &CancellationToken) -> Result<Receipt> {
            let mut writer = self.0.lock().unwrap();
            if writer.down { return Err(unknown_outcome()); }
            let fingerprint = request.custody_request_digest.unwrap();
            if let Some((decided, receipt)) = writer.decided.get(&request.key) {
                if *decided != fingerprint { return Err(Anomaly::new(AnomalyCategory::Conflict, DECIDED_KEY, "taken")); }
                return Ok(Receipt { replayed: true, ..receipt.clone() });
            }
            let outcome = writer.decisions.pop_front().unwrap();
            let applies = outcome == Outcome::Then;
            let receipt = Receipt {
                key: request.key.clone(), basis: rtdb_types::rtdb_v1::Basis::new([1; 16], writer.decided.len() as u64 + 1),
                system_time: Timestamp(1), outcome, replayed: false, erasure: None, decision_clock: None, store_reading: None, adapter: None,
            };
            writer.decided.insert(request.key, (fingerprint, receipt.clone()));
            if applies {
                writer.applied += 1;
                if writer.down_after_applying { writer.down = true; return Err(unknown_outcome()); }
            }
            Ok(receipt)
        }

        async fn tx_status(&self, key: &[u8], _: &CancellationToken) -> Result<Receipt> {
            let writer = self.0.lock().unwrap();
            if writer.down { return Err(unknown_outcome()); }
            writer.decided.get(key).map(|(_, receipt)| Receipt { replayed: true, ..receipt.clone() })
                .ok_or_else(|| Anomaly::new(AnomalyCategory::NotFound, "rtdb/unknown-transaction", "No outcome is recorded"))
        }
    }

    /// Resolves every attempt to the same empty write, counting them.
    #[derive(Default)]
    struct Resolutions(usize);

    #[async_trait]
    impl Resolve for Resolutions {
        async fn resolve(&mut self) -> Result<Resolved> {
            self.0 += 1;
            Ok(Resolved { ops: Vec::new(), claim: Claim::from_bytes(vec![1]) })
        }
    }

    async fn run(writer: &FakeWriter, resolutions: &mut Resolutions) -> Result<(Vec<u8>, Decided)> {
        let retry = RetryKey::new(Some("alice"), &Some("order-7".into()));
        decide(writer, &retry, [9; 32], First::None, resolutions, &MemoryBudget::new(1 << 20), &CancellationToken::new()).await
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
        let (decided, ()) = tokio::join!(run(&writer, &mut Resolutions::default()), recover);
        let (key, Decided::Receipt(answer)) = decided.unwrap() else { panic!("the write is answered a receipt") };
        assert_eq!(key, RetryKey::new(Some("alice"), &Some("order-7".into())).attempt(0), "no new attempt key is started");
        assert_eq!((answer.outcome, answer.replayed), (Outcome::Then, true));
        assert_eq!(writer.0.lock().unwrap().applied, 1);
    }

    #[tokio::test]
    async fn a_conflict_on_a_transaction_its_client_read_is_refused_40001_at_once_and_counted() {
        let writer = FakeWriter::default();
        writer.0.lock().unwrap().decisions = [Outcome::Otherwise { failed: vec![0] }].into();
        let before = conflicts::interactive();
        let mut resolutions = Resolutions::default();
        let read = First::Read(Resolved { ops: Vec::new(), claim: Claim::from_bytes(vec![1]) });
        let retry = RetryKey::new(Some("alice"), &None);
        let refused = decide(&writer, &retry, [9; 32], read, &mut resolutions, &MemoryBudget::new(1 << 20), &CancellationToken::new()).await.err().unwrap();
        assert_eq!(refused.code, "rtdb/serialization-failure");
        assert_eq!(refused.context.get("sql-state"), Some(&Value::from("40001")));
        assert_eq!(resolutions.0, 0, "the transaction is not resolved again");
        assert!(conflicts::interactive() > before);
    }

    #[tokio::test]
    async fn another_write_under_a_decided_key_is_refused_rather_than_answered() {
        let writer = FakeWriter::default();
        writer.0.lock().unwrap().decisions = [Outcome::Then].into();
        run(&writer, &mut Resolutions::default()).await.unwrap();
        let retry = RetryKey::new(Some("alice"), &Some("order-7".into()));
        let other = decide(&writer, &retry, [8; 32], First::None, &mut Resolutions::default(), &MemoryBudget::new(1 << 20), &CancellationToken::new()).await;
        assert!(matches!(other, Ok((_, Decided::TakenKey))));
    }
}
