//! A session's writes to a placed Multi database: resolved at one tracked read of it, then decided by its writer as one
//! `rtdb.v1.Transact` guarded by that read's claim, through the path a client's `Transact` takes.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Weak};

use async_trait::async_trait;
use rtdb_fold::table_catalog::Admission;
use rtdb_tx::transact::{session_ops, unnamed_entities};
use rtdb_index_meta::CustodyGroupId;
use rtdb_resolve::{SqlResolve, WriterBatch};
use rtdb_sql::PreparedDml;
use rtdb_tx::ScheduledOperation;
use rtdb_tx::ScheduledWrite;
use rtdb_tx::{SubmitOptions, TransactionResult, TxOp};
use rtdb_types::{Anomaly, AnomalyCategory, AnomalyKind, Result, TableRef, Timestamp, rtdb_v1::{At, ClaimEvidence}};
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

use rtdb_session::{FirstAttempt, QueryBasis, QueryCapture, ResolveAttempt, ResolvedWrite, RetryKey, TransactionCapture, TransactionWrite, complete_write};

use crate::{Database, PlacedQueryCapture};
use crate::serving::{QuerySource, ServingDriver, claim_scope, cut::Reads};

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
    async fn first(self, database: &Arc<Database>, cancellation: &CancellationToken) -> Result<FirstAttempt> {
        if !self.attachment.upgrade().is_some_and(|attachment| Arc::ptr_eq(&attachment, database)) {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/transaction-attachment",
                "The database was attached again during the transaction"));
        }
        let read = self.read;
        let resolved = finish(database, self.batch, cancellation).await?;
        Ok(if read { FirstAttempt::Read(resolved) } else { FirstAttempt::Unread(resolved) })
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
    let retry = RetryKey::from_options(&options)?;
    let options = SubmitOptions { user_metadata: None, ..options };
    let operations: Vec<TxOp> = operations.into_iter().map(ScheduledOperation::into_operation).collect();
    let fingerprint = fingerprint(database, &operations, &options)?;
    let first = match open {
        Some(open) => open.first(database, cancellation).await?,
        None => FirstAttempt::None,
    };
    let memory = &database.memory;
    let mut fresh = FreshRead { database, driver, operations: &operations, options: &options, now: &now, cancellation };
    complete_write(writer, &retry, fingerprint, first, &mut fresh, memory, cancellation).await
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
impl<F: Fn() -> Timestamp + Send + Sync> ResolveAttempt for FreshRead<'_, F> {
    async fn resolve(&mut self) -> Result<ResolvedWrite> {
        let (mut batch, _) = open_batch(&self.database.resolve, self.driver, self.options.clone(), (self.now)(), self.cancellation).await?;
        for operation in self.operations {
            batch.apply(ScheduledOperation::from(operation.clone())).await?;
        }
        finish(self.database, batch, self.cancellation).await
    }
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
async fn finish(database: &Database, batch: WriterBatch, cancellation: &CancellationToken) -> Result<ResolvedWrite> {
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
    Ok(ResolvedWrite { ops, claim })
}

fn no_writer() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb/no-writer", "The attachment has no writer").with_kind(AnomalyKind::NoWriter)
}
