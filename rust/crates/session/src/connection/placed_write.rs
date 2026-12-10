//! A session's writes to a placed Multi database: resolved at one tracked read of it, then decided by its writer as one
//! `rtdb.v1.Transact` guarded by that read's claim, through the path a client's `Transact` takes.
//!
//! At N > 1 the read spans every shard at one version `v_r`, and the write resolves against all of it as one read: each
//! part serves the rows its shard owns, with the write's own writes over every part (SHARD-v1 §4, §6.2). The request is
//! anchored by the places its operations name ([`super::placed_route`]): at one of them where one shard owns them all,
//! so that shard's writer decides it alone; and where they span shards, at the shard that coordinates it as one
//! cross-shard transaction (§6). Either way the writer checks the write's claim, taken at `v_r`, against every shard it
//! read, at the version below its decision's, so the write commits only as it would have resolved there.

use std::collections::BTreeSet;
use std::sync::{Arc, Weak};

use async_trait::async_trait;
use rtdb_budget::memory::MemoryBudget;
use rtdb_cell::database_handle::placement::Placement;
use rtdb_cell::database_handle::read_capture::DatabaseRead;
use rtdb_cell::database_handle::read_progress::InflightBasis;
use rtdb_cell::database_handle::transaction::ResolvedEffects;
use rtdb_keys::claim_reads::ClaimReads;
use rtdb_query::OverlaidCapture;
use rtdb_tx::resolution::{ResolutionBatch, ReturnedRows, WriteIntent};
use rtdb_tx::transaction_api::submission::SubmitOptions;
use rtdb_tx::transaction_result::TransactionResult;
use rtdb_tx::values::TxOp;
use rtdb_value::{error::{Anomaly, Result}, id::Place, labels::DecisionVisibility, timestamp::Timestamp};
use tokio_util::sync::CancellationToken;

use super::placed_route::operation_places_in;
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

/// A write's batch, and at N > 1 the places its operations named.
struct Staged {
    batch: Box<dyn ResolutionBatch>,
    visibility: DecisionVisibility,
    across: Option<Across>,
}

/// A write whose read spans every shard (SHARD-v1 §4).
struct Across {
    /// The read across every shard at one version, whose home part binds the write's statements.
    view: DatabaseRead,
    /// The places the write's operations named so far, by which its request is anchored; `None` once one named places
    /// it cannot bound.
    places: Option<BTreeSet<Place>>,
}

impl Across {
    /// Adds the places `operation` names: a move of a row across shards names its old place and its new one.
    fn name(&mut self, database: &str, operation: &TxOp, memory: &Arc<MemoryBudget>) -> Result<()> {
        let named = operation_places_in(database, &self.view, operation, memory)?;
        self.places = match (self.places.take(), named) {
            (Some(mut places), Some(named)) => {
                places.extend(named);
                Some(places)
            }
            _ => None,
        };
        Ok(())
    }

    /// The place the write's request is anchored at, by home's placement map in the write's read.
    fn anchor(&self) -> Place {
        self.view.shard_parts()
            .and_then(|parts| Placement::new(&parts.placement).anchor_write(self.places.as_ref()))
            .map_or(Place::Home, |route| route.anchor)
    }
}

pub async fn open_placed_write(database: &Arc<Database>, options: SubmitOptions, visibility: DecisionVisibility, now: Timestamp, cancellation: &CancellationToken) -> Result<OpenWrite> {
    let driver = database.serving();
    let options = SubmitOptions { user_metadata: None, ..options };
    let staged = open_batch(database.as_ref(), driver, options, visibility, now, cancellation).await?;
    Ok(OpenWrite::new(PlacedWrite { attachment: Arc::downgrade(database), staged }))
}

impl PlacedWrite {
    pub(crate) async fn apply(&mut self, operation: TxOp) -> Result<()> {
        if self.staged.across.is_none() {
            return self.staged.batch.apply(operation).await;
        }
        let database = self.attachment.upgrade().ok_or_else(|| Anomaly::from_code(crate::errors::TRANSACTION_ATTACHMENT, "The database was detached during the transaction"))?;
        apply_staged(database.as_ref(), &mut self.staged, operation).await
    }

    pub(crate) async fn apply_returning(&mut self, operation: &TxOp) -> Result<ReturnedRows> {
        let TxOp::Sql { sql, args } = operation else {
            return Err(Anomaly::from_code(crate::errors::STATEMENT_KIND, "RETURNING requires a SQL mutation"));
        };
        if let Some(across) = &mut self.staged.across {
            let database = self.attachment.upgrade().ok_or_else(|| Anomaly::from_code(
                crate::errors::TRANSACTION_ATTACHMENT, "The database was detached during the transaction",
            ))?;
            across.name(database.name(), operation, &database.memory)?;
        }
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
pub async fn submit_placed_write(
    database: &Arc<Database>, operations: Vec<TxOp>, options: SubmitOptions, open: Option<OpenWrite>,
    visibility: DecisionVisibility, mut submitting: Submitting, clocks: SubmitClocks<'_>, now: impl Fn() -> Timestamp + Send + Sync,
    cancellation: &CancellationToken,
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
    complete_write(&writer, &mut submitting, user.as_deref(), fingerprint, first, &mut fresh, clocks, memory, cancellation).await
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
            apply_staged(self.database.as_ref(), &mut staged, operation.clone()).await?;
        }
        finish(self.database.as_ref(), staged, self.cancellation).await
    }
}

/// Opens the write's batch at a linearizable read: at N > 1 one across every shard at one version, which the batch
/// reads as one.
async fn open_batch(
    database: &Database, driver: &Attachment, options: SubmitOptions, visibility: DecisionVisibility, now: Timestamp, cancellation: &CancellationToken,
) -> Result<Staged> {
    let read = driver.query().write_read(cancellation).await?;
    let across = read.shard_parts().is_some()
        .then(|| Across { view: read.clone(), places: Some(BTreeSet::new()) });
    let batch = batch_at(database, read, now, options, visibility.clone())?;
    Ok(Staged { batch, across, visibility })
}

/// The batch resolving against `read`: at one shard against it, and across shards against every part of it as
/// one read.
fn batch_at(database: &Database, read: DatabaseRead, now: Timestamp, options: SubmitOptions, visibility: DecisionVisibility) -> Result<Box<dyn ResolutionBatch>> {
    if let Some(shards) = read.shard_base() {
        return database.open_across(shards, now, options, visibility);
    }
    database.open_batch(read, now, options, visibility)
}

/// Applies `operation` to the write's batch; across shards, once the places it names are added to the write's.
async fn apply_staged(database: &Database, staged: &mut Staged, operation: TxOp) -> Result<()> {
    if let Some(across) = &mut staged.across {
        across.name(database.name(), &operation, &database.memory)?;
    }
    staged.batch.apply(operation).await
}

/// Resolves the writes and seals their footprint at the cut they read. Across shards the request is anchored by the
/// places its operations named, so the writer routes it to the shard that decides it, alone or as a cross-shard
/// transaction's coordinator.
async fn finish(database: &Database, staged: Staged, cancellation: &CancellationToken) -> Result<ClaimedWrite> {
    let Staged { batch, across, visibility } = staged;
    let anchor = across.as_ref().map_or(Place::Home, Across::anchor);
    let (catalog_effects, row_effects, evidence) = database.finish_batch(batch).await?.into_parts();
    let ops = ResolvedEffects::from((catalog_effects, row_effects)).anchored_at(anchor);
    let authority = database.serving().read_tokens();
    let claim = cancellation.run_until_cancelled(authority.seal_claim(&evidence)).await
        .ok_or_else(|| Anomaly::from_code(crate::errors::REQUEST_CANCELLED, "The request was cancelled"))??;
    Ok(ClaimedWrite { ops, claim, visibility })
}
