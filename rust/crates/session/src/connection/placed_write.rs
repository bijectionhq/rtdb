//! A session's writes to a placed Multi database: resolved at one tracked read of it, then decided by its writer as one
//! `rtdb.v1.Transact` guarded by that read's claim, through the path a client's `Transact` takes.
use std::sync::{Arc, Weak};

use async_trait::async_trait;
use rtdb_database::read_progress::InflightBasis;
use rtdb_database::transaction::ResolvedEffects;
use rtdb_domain::claim::ClaimReads;
use rtdb_query::OverlaidCapture;
use rtdb_tx::resolution::{ResolutionBatch, ReturnedRows, WriteIntent};
use rtdb_tx::transaction_api::submission::SubmitOptions;
use rtdb_tx::transaction_result::TransactionResult;
use rtdb_tx::values::TxOp;
use rtdb_value::{error::{Anomaly, Result}, labels::DecisionVisibility, timestamp::Timestamp};
use tokio_util::sync::CancellationToken;

use crate::connection::{ClaimedWrite, FirstAttempt, OpenWrite, ResolveAttempt, SubmitClocks, complete_write};
use crate::txn::Submitting;
use crate::session::QueryBasis;
use crate::node_runtime::Database;
use crate::serving::Attachment;
use crate::{QueryCapture, TransactionCapture};

pub struct PlacedBatchRead {
    /// The write's one database with the batch's writes over its read (Pass J §3.1).
    pub capture: OverlaidCapture,
    pub inflight: InflightBasis,
    pub current_time: Timestamp,
    pub claim_reads: Arc<ClaimReads>,
}

/// A session's write staged on its placed database, resolving as its statements run.
pub struct PlacedWrite {
    attachment: Weak<Database>,
    staged: Staged,
}

struct Staged {
    batch: Box<dyn ResolutionBatch>,
    visibility: DecisionVisibility,
}

pub async fn open_placed_write(database: &Arc<Database>, options: SubmitOptions, visibility: DecisionVisibility, now: Timestamp, cancellation: &CancellationToken) -> Result<OpenWrite> {
    let driver = database.serving();
    let options = SubmitOptions { user_metadata: None, ..options };
    let staged = open_batch(database.as_ref(), driver, options, visibility, now, cancellation).await?;
    Ok(OpenWrite::new(PlacedWrite { attachment: Arc::downgrade(database), staged }))
}

impl PlacedWrite {
    pub(crate) async fn apply(&mut self, operation: TxOp) -> Result<()> {
        self.staged.batch.apply(operation).await
    }

    pub(crate) async fn apply_returning(&mut self, operation: &TxOp) -> Result<ReturnedRows> {
        let TxOp::Sql { sql, args } = operation else {
            return Err(Anomaly::from_code(crate::errors::STATEMENT_KIND, "RETURNING requires a SQL mutation"));
        };
        self.staged.batch.apply_returning(sql, args.as_ref()).await
    }

    pub(crate) fn capture(&self, timezone: String) -> Result<QueryBasis<QueryCapture<Database>>> {
        let database = self.attachment.upgrade().ok_or_else(|| Anomaly::from_code(crate::errors::TRANSACTION_ATTACHMENT, "The database was detached during the transaction"))?;
        let PlacedBatchRead { capture, inflight, current_time, claim_reads } = database.batch_read(self.staged.batch.as_ref())?;
        let capture = TransactionCapture {
            attachment: self.attachment.clone(), capture, inflight, current_time, claim_reads,
        };
        Ok(QueryBasis {
            snapshot: rtdb_value::position::TimeBasis::default(), current_time: capture.current_time.into(),
            capture: Some(QueryCapture::Transaction(Arc::new(capture))),
            resume_token: None, has_await_floor: false, snapshot_time: None, timezone,
        })
    }
}

/// Resolves `operations` against a linearizable read of `database`, or takes `open`'s resolution of them, and has its
/// writer decide them under `submitting`'s one key, again at a fresh read while the database changed in between and its
/// client read nothing inside the transaction.
/// Every send carries the transaction's key and its `not_after` and is fingerprinted by the operations its client sent,
/// so a client resending them under the same key is answered the outcome the writer decided rather than applying them
/// twice, and different operations under that key are refused.
#[allow(clippy::too_many_arguments)]
#[allow(clippy::too_many_arguments)]
pub async fn submit_placed_write(
    database: &Arc<Database>, operations: Vec<TxOp>, options: SubmitOptions, open: Option<OpenWrite>,
    visibility: DecisionVisibility, admitted: Option<rtdb_domain::admission::PermitProvenance>, mut submitting: Submitting,
    clocks: SubmitClocks<'_>, now: impl Fn() -> Timestamp + Send + Sync, cancellation: &CancellationToken,
) -> Result<TransactionResult> {
    let driver = database.serving();
    let writer = driver.write();
    let user = options.user.clone();
    let intent = WriteIntent::new(operations, SubmitOptions { user_metadata: None, ..options });
    let memory = &database.memory;
    let fingerprint = intent.fingerprint(memory)?;
    let first = match open {
        Some(open) => open.resolve_first(|staged| async move {
            if !staged.attachment.upgrade().is_some_and(|attachment| Arc::ptr_eq(&attachment, database)) {
                return Err(Anomaly::from_code(crate::errors::TRANSACTION_ATTACHMENT, "The database was attached again during the transaction"));
            }
            finish(database.as_ref(), staged.staged, cancellation).await
        }).await?,
        None => FirstAttempt::None,
    };
    let mut fresh = FreshRead { database, driver, intent: &intent, visibility, now: &now, cancellation };
    complete_write(&writer, &mut submitting, user.as_deref(), fingerprint, admitted.as_ref(), first, &mut fresh, clocks, memory, cancellation).await
}

struct FreshRead<'a, F> {
    database: &'a Arc<Database>,
    driver: &'a Attachment,
    intent: &'a WriteIntent,
    visibility: DecisionVisibility,
    now: &'a F,
    cancellation: &'a CancellationToken,
}

#[async_trait]
impl<F: Fn() -> Timestamp + Send + Sync> ResolveAttempt for FreshRead<'_, F> {
    async fn resolve(&mut self) -> Result<ClaimedWrite> {
        let mut staged = open_batch(self.database.as_ref(), self.driver, self.intent.options.clone(), self.visibility.clone(), (self.now)(), self.cancellation).await?;
        for operation in &self.intent.operations {
            staged.batch.apply(operation.clone()).await?;
        }
        finish(self.database.as_ref(), staged, self.cancellation).await
    }
}

/// Opens the write's batch at a linearizable read.
async fn open_batch(
    database: &Database, driver: &Attachment, options: SubmitOptions, visibility: DecisionVisibility, now: Timestamp, cancellation: &CancellationToken,
) -> Result<Staged> {
    let read = driver.query().write_read(cancellation).await?;
    let batch = database.open_batch(read, now, options, visibility.clone())?;
    Ok(Staged { batch, visibility })
}

/// Resolves the writes and seals their footprint at the cut they read.
async fn finish(database: &Database, staged: Staged, cancellation: &CancellationToken) -> Result<ClaimedWrite> {
    let Staged { batch, visibility } = staged;
    let (catalog_effects, row_effects, evidence) = database.finish_batch(batch).await?.into_parts();
    let ops = ResolvedEffects::from((catalog_effects, row_effects));
    let authority = database.serving().placed().read_tokens();
    let claim = cancellation.run_until_cancelled(authority.seal_claim(&evidence)).await
        .ok_or_else(|| Anomaly::from_code(rtdb_database::errors::REQUEST_CANCELLED, "The request was cancelled"))??;
    Ok(ClaimedWrite { ops, claim, visibility })
}
