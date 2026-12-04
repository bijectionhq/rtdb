//! A session's writes to a placed Multi database: resolved at one tracked read of it, then decided by its writer as one
//! `rtdb.v1.Transact` guarded by that read's claim, through the path a client's `Transact` takes.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Weak};

use async_trait::async_trait;
use rtdb_columnar::MemoryBudget;
use rtdb_index::catalog::pressure::Admission;
use rtdb_tx::transact::{CustodyGroupId, Guard, Op, Outcome, Receipt, Transact, Window, session_ops, unnamed_entities};
use rtdb_tx::{BOUNDED_RETRY_METADATA_KEY, ResolveContext, RetainedAnomaly, ScheduledOperation, SubmitOptions, TransactionResult, TxOp, WriterBatch};
use rtdb_types::{Anomaly, AnomalyCategory, AnomalyKind, Result, TableRef, Timestamp, TransactionKey, TxId, Value, rtdb_v1::{At, Claim}};
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

use crate::Database;
use crate::serving::{QuerySource, ServingDriver, Writer, cut::Reads};

/// How many attempts a write its client did not read inside is decided in: each one after a decided conflict is
/// resolved again at a fresh read. Its client saw nothing of the earlier read, so a fresh resolution is the serial
/// execution it asked for.
const ATTEMPTS: u32 = 16;

/// The writer's refusal of a key it already decided for a request with another fingerprint.
const DECIDED_KEY: &str = "rtdb/idempotency-key";

/// A read-write transaction's writes, resolved as its statements run against the snapshot its first statement read,
/// under the claim that read sealed. Its own reads see the writes so far ([`Self::read`]).
pub struct OpenWrite {
    attachment: Weak<Database>,
    claim: Claim,
    groups: BTreeSet<CustodyGroupId>,
    batch: WriterBatch,
    read: bool,
}

impl OpenWrite {
    /// Opens a transaction at a tracked, linearizable read of `database`.
    pub(crate) async fn open(database: &Arc<Database>, options: SubmitOptions, now: Timestamp, cancellation: &CancellationToken) -> Result<Self> {
        let driver = database.serving_driver().ok_or_else(no_writer)?;
        let options = SubmitOptions { user_metadata: None, ..options };
        let (batch, claim, groups) = open_batch(&resolve_context(database), driver, options, now, cancellation).await?;
        Ok(Self { attachment: Arc::downgrade(database), claim, groups, batch, read: false })
    }

    pub(crate) async fn apply(&mut self, operation: ScheduledOperation) -> Result<()> { self.batch.apply(operation).await }

    /// The snapshot with the transaction's writes so far, for a read inside it; from then on a conflict at commit is
    /// the client's to retry.
    pub(crate) fn read(&mut self) -> Result<crate::TransactionCapture> {
        self.read = true;
        self.capture()
    }

    /// [`Self::read`] for preparing a statement, which shows the client no rows.
    pub(crate) fn capture(&self) -> Result<crate::TransactionCapture> {
        Ok(crate::TransactionCapture {
            attachment: self.attachment.clone(),
            read: self.batch.read()?,
            inflight: rtdb_index::erase_inflight::InflightBasis::of(self.batch.base()),
            groups: self.groups.clone(),
            current_time: self.batch.system_time()?,
        })
    }

    /// The attempt this transaction resolved as its statements ran, for `database`'s writer to decide first.
    async fn first(self, database: &Arc<Database>) -> Result<First> {
        if !self.attachment.upgrade().is_some_and(|attachment| Arc::ptr_eq(&attachment, database)) {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/transaction-attachment",
                "The database was attached again during the transaction"));
        }
        let read = self.read;
        let resolved = Resolved { ops: finish(database, self.batch).await?, claim: self.claim };
        Ok(if read { First::Read(resolved) } else { First::Unread(resolved) })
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
    database: &Arc<Database>, operations: Vec<ScheduledOperation>, options: SubmitOptions, open: Option<OpenWrite>,
    now: impl Fn() -> Timestamp + Send + Sync, cancellation: &CancellationToken,
) -> Result<TransactionResult> {
    let driver = database.serving_driver().ok_or_else(no_writer)?;
    let writer = driver.writer().ok_or_else(no_writer)?;
    let retry = RetryKey::new(options.user.as_deref(), &client_key(&options)?);
    let options = SubmitOptions { user_metadata: None, ..options };
    let operations: Vec<TxOp> = operations.into_iter().map(ScheduledOperation::into_operation).collect();
    let fingerprint = fingerprint(database, &operations, &options)?;
    let first = match open {
        Some(open) => open.first(database).await?,
        None => First::None,
    };
    let memory = &database.resolve.memory;
    let mut fresh = FreshRead { database, context: resolve_context(database), driver, operations: &operations, options: &options, now: &now, cancellation };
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
    context: Arc<ResolveContext>,
    driver: &'a dyn ServingDriver,
    operations: &'a [TxOp],
    options: &'a SubmitOptions,
    now: &'a F,
    cancellation: &'a CancellationToken,
}

#[async_trait]
impl<F: Fn() -> Timestamp + Send + Sync> Resolve for FreshRead<'_, F> {
    async fn resolve(&mut self) -> Result<Resolved> {
        let (mut batch, claim, _) = open_batch(&self.context, self.driver, self.options.clone(), (self.now)(), self.cancellation).await?;
        for operation in self.operations {
            batch.apply(ScheduledOperation::from(operation.clone())).await?;
        }
        Ok(Resolved { ops: finish(self.database, batch).await?, claim })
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
async fn decide(
    writer: &dyn Writer, retry: &RetryKey, fingerprint: [u8; 32], mut first: First, fresh: &mut dyn Resolve,
    memory: &Arc<MemoryBudget>, cancellation: &CancellationToken,
) -> Result<(Vec<u8>, Decided)> {
    let read = matches!(first, First::Read(_));
    for attempt in 0..ATTEMPTS {
        let key = retry.attempt(attempt);
        let resolved = match std::mem::replace(&mut first, First::None) {
            First::Read(resolved) | First::Unread(resolved) => resolved,
            First::None => fresh.resolve().await?,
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

/// Has `writer` decide `request`; `None` where it decided the key for another fingerprint.
async fn send(writer: &dyn Writer, request: Transact, cancellation: &CancellationToken) -> Result<Option<Receipt>> {
    match writer.transact(request, cancellation).await {
        Ok(receipt) => Ok(Some(receipt)),
        Err(error) if error.code == DECIDED_KEY => Ok(None),
        Err(error) => Err(error),
    }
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
    let source = rtdb_tx::prepare_scheduled_submission(
        operations.iter().cloned().map(ScheduledOperation::from), options.clone(), database.name(),
        &database.resolve.memory, &rtdb_sql::PrepareOptions::default(),
    )?;
    Ok(Sha256::digest(source.encode()?.into_bytes()).into())
}

fn resolve_context(database: &Database) -> Arc<ResolveContext> {
    // Resolution reads the writer's files, which the attachment's own pool does not open.
    Arc::new(ResolveContext { storage: Arc::clone(&database.storage), ..ResolveContext::clone(&database.resolve) })
}

/// A batch at a tracked, linearizable read, with the read's claim and the custody groups it read.
async fn open_batch(
    context: &Arc<ResolveContext>, driver: &dyn ServingDriver, options: SubmitOptions, now: Timestamp, cancellation: &CancellationToken,
) -> Result<(WriterBatch, Claim, BTreeSet<CustodyGroupId>)> {
    let view = driver.query(QuerySource::new(At::Linearizable, Reads::Unknown), true, now, cancellation).await?;
    if view.custody_scan.is_some() {
        return Err(Anomaly::unsupported("rtdb.multi/session-custody", "A session write cannot resolve against custody-sealed rows"));
    }
    let claim = view.claim.ok_or_else(|| Anomaly::fault("rtdb.multi/session-claim", "A tracked read returned no claim"))?;
    Ok((WriterBatch::open(view.snapshot, now, options, Arc::clone(context))?, claim, view.custody_groups))
}

/// The operations `batch` staged, with the ids of the entities it names by iid alone read from its base.
async fn finish(database: &Database, batch: WriterBatch) -> Result<Vec<Op>> {
    let base = batch.base().clone();
    let staged = batch.stage()?;
    let mut ids = BTreeMap::new();
    for (table, iids) in unnamed_entities(&staged)? {
        let mut admission = Admission::read(&database.resolve.memory)?;
        let found = rtdb_query::entities_ever(base.head(), &database.storage, &table, None, &iids, &mut admission).await?;
        ids.insert(table, found);
    }
    let meta = &base.head().meta;
    let index_tables: BTreeMap<&str, &TableRef> = meta.tables(meta.head().basis)
        .flat_map(|(table, definition)| definition.indexes.keys().chain(definition.ranked_indexes.keys()).map(move |name| (name.as_str(), table)))
        .collect();
    session_ops(&staged, &ids, |name| index_tables.get(name).map(|table| (*table).clone()))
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
/// from a key of its own.
struct RetryKey([u8; 32]);

impl RetryKey {
    fn new(user: Option<&str>, client: &Option<String>) -> Self {
        let mut hash = Sha256::new();
        hash.update(b"rtdb.multi/session-write/v1\0");
        for part in [user.unwrap_or_default().as_bytes(), client.as_deref().unwrap_or_default().as_bytes()] {
            hash.update((part.len() as u64).to_be_bytes());
            hash.update(part);
        }
        if client.is_none() { hash.update(uuid::Uuid::new_v4().as_bytes()); }
        Self(hash.finalize().into())
    }

    fn attempt(&self, attempt: u32) -> Vec<u8> {
        let mut hash = Sha256::new();
        hash.update(self.0);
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

/// The database changed after a transaction read it: only its client can tell whether what it read still holds.
fn read_conflict() -> Anomaly {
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
}
