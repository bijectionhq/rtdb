//! A session's writes to a placed Multi database: resolved at one tracked read of it, then decided by its writer as one
//! `rtdb.v1.Transact` guarded by that read's claim, through the path a client's `Transact` takes.

use std::collections::BTreeMap;
use std::sync::Arc;

use rtdb_index::catalog::pressure::Admission;
use rtdb_tx::transact::{Guard, Outcome, Receipt, Transact, Window, session_ops, unnamed_entities};
use rtdb_tx::{BOUNDED_RETRY_METADATA_KEY, ResolveContext, RetainedAnomaly, ScheduledOperation, SubmitOptions, TransactionResult, TxOp, WriterBatch};
use rtdb_types::{Anomaly, AnomalyCategory, AnomalyKind, Result, TableRef, Timestamp, TransactionKey, TxId, Value, rtdb_v1::At};
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

use crate::Database;
use crate::serving::{QuerySource, cut::Reads};

/// How often a write no client read inside is resolved again when its database changed between its read and its decision.
/// Its client saw nothing of the earlier read, so a fresh resolution is the serial execution it asked for.
const ATTEMPTS: u32 = 16;

/// The writer's refusal of a key it already decided for a request with another fingerprint.
const DECIDED_KEY: &str = "rtdb/idempotency-key";

/// Resolves `operations` against a linearizable read of `database` and has its writer decide them, again at a fresh
/// read while the database changed in between. Each attempt is keyed from the write's retry key and fingerprinted by
/// the operations its client sent, so a client resending them under the same idempotency key is answered the outcome
/// of the attempt the writer decided rather than applying them twice, and different operations under that key are
/// refused.
pub(crate) async fn submit(
    database: &Database, operations: Vec<ScheduledOperation>, options: SubmitOptions, now: impl Fn() -> Timestamp,
    cancellation: &CancellationToken,
) -> Result<TransactionResult> {
    let driver = database.serving_driver().ok_or_else(no_writer)?;
    let writer = driver.writer().ok_or_else(no_writer)?;
    let retry = RetryKey::new(options.user.as_deref(), &client_key(&options)?);
    let options = SubmitOptions { user_metadata: None, ..options };
    let operations: Vec<TxOp> = operations.into_iter().map(ScheduledOperation::into_operation).collect();
    let fingerprint = fingerprint(database, &operations, &options)?;
    // Resolution reads the writer's files, which the attachment's own pool does not open.
    let context = Arc::new(ResolveContext { storage: Arc::clone(&database.storage), ..ResolveContext::clone(&database.resolve) });
    let memory = &database.resolve.memory;
    for attempt in 0..ATTEMPTS {
        let key = retry.attempt(attempt);
        let mut request = resolve(database, &context, driver, &operations, &options, key.clone(), now(), cancellation).await?;
        request.custody_request_digest = Some(fingerprint);
        let receipt = match writer.transact(request, cancellation).await {
            Err(error) if error.code == DECIDED_KEY => {
                let original = writer.tx_status(&key, cancellation).await?;
                let error = Anomaly::new(AnomalyCategory::Conflict, "rtdb/idempotency-conflict",
                    "The idempotency key names a different transaction");
                return Ok(TransactionResult::Aborted { tx_key: tx_key(&original)?, error: Some(RetainedAnomaly::new(error, memory)?) });
            }
            receipt => receipt?,
        };
        match receipt.outcome {
            Outcome::Then => return Ok(TransactionResult::Committed { tx_key: tx_key(&receipt)? }),
            Outcome::Otherwise { .. } => continue,
            Outcome::Refused { ref error } => {
                let error = RetainedAnomaly::new(error.clone(), memory)?;
                return Ok(TransactionResult::Aborted { tx_key: tx_key(&receipt)?, error: Some(error) });
            }
            ref outcome => return Err(Anomaly::fault("rtdb.multi/session-outcome", format!("A session write settled {outcome:?}"))),
        }
    }
    Err(serialization_failure())
}

/// The digest of the operations as their client sent them, in the encoding a source log records them in.
fn fingerprint(database: &Database, operations: &[TxOp], options: &SubmitOptions) -> Result<[u8; 32]> {
    let source = rtdb_tx::prepare_scheduled_submission(
        operations.iter().cloned().map(ScheduledOperation::from), options.clone(), database.name(),
        &database.resolve.memory, &rtdb_sql::PrepareOptions::default(),
    )?;
    Ok(Sha256::digest(source.encode()?.into_bytes()).into())
}

#[allow(clippy::too_many_arguments)]
async fn resolve(
    database: &Database, context: &Arc<ResolveContext>, driver: &dyn crate::serving::ServingDriver, operations: &[TxOp], options: &SubmitOptions,
    key: Vec<u8>, now: Timestamp, cancellation: &CancellationToken,
) -> Result<Transact> {
    let view = driver.query(QuerySource::new(At::Linearizable, Reads::Unknown), true, now, cancellation).await?;
    if view.custody_scan.is_some() {
        return Err(Anomaly::unsupported("rtdb.multi/session-custody", "A session write cannot resolve against custody-sealed rows"));
    }
    let claim = view.claim.ok_or_else(|| Anomaly::fault("rtdb.multi/session-claim", "A tracked read returned no claim"))?;
    let mut batch = WriterBatch::open(view.snapshot.snapshot().clone(), now, options.clone(), Arc::clone(context))?;
    for operation in operations {
        batch.apply(ScheduledOperation::from(operation.clone())).await?;
    }
    let staged = batch.stage()?;
    let mut ids = BTreeMap::new();
    for (table, iids) in unnamed_entities(&staged)? {
        let mut admission = Admission::read(&database.resolve.memory)?;
        let found = rtdb_query::entities_ever(view.snapshot.head(), &database.storage, &table, None, &iids, &mut admission).await?;
        ids.insert(table, found);
    }
    let meta = &view.snapshot.head().meta;
    let index_tables: BTreeMap<&str, &TableRef> = meta.tables(meta.head().basis)
        .flat_map(|(table, definition)| definition.indexes.keys().chain(definition.ranked_indexes.keys()).map(move |name| (name.as_str(), table)))
        .collect();
    let ops = session_ops(&staged, &ids, |name| index_tables.get(name).map(|table| (*table).clone()))?;
    drop(staged);
    let mut request = Transact {
        key, require: Vec::new(), window: Window::default(), guards: vec![Guard::Unchanged(claim)], ops,
        otherwise: Vec::new(), requires: Vec::new(), custody_request_digest: None, request_memory: None,
    };
    let bytes = request.canonical_request()?.as_bytes().len();
    request.request_memory = Some(database.resolve.memory.reserve(bytes)?);
    Ok(request)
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
