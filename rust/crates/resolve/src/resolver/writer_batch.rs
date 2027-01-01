use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_storage_encoding::id::{EntityId, Iid, TableRef};
use std::{collections::BTreeMap, sync::Arc};

use rtdb_fold_persisted::live::TransactionBuffer;
use rtdb_fold_persisted::read::Read;
use rtdb_catalog::Admission;
use rtdb_domain::claim::reads::ClaimReads;
use rtdb_domain::claim::evidence::{ClaimBinding, ClaimEvidence};
use {rtdb_storage_encoding::position::{TransactionKey, TxId}, rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_domain::scope::DecisionScope};

use super::{OpenTransaction, SqlResolve};
use crate::lower::{put_localities, session_ops, unnamed_entities};
use rtdb_tx::resolution::{ResolutionBatch, ResolvedWrite, Resolver};
use rtdb_tx_contract::returned_rows::ReturnedRows;
use rtdb_tx::transact::RecordRoom;
use rtdb_tx::system_time::{DEFAULT_SYSTEM_TIME_LEAD_MICROS, TimeReq, assign, time_refusal};
use rtdb_tx_contract::transaction_api::submission::SubmitOptions;
use rtdb_tx_contract::values::TxOp;

#[path = "writer_batch_w50_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod writer_batch_w50_step;

#[path = "writer_batch_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod writer_batch_step;
use writer_batch_step as step;

/// The writes of a transaction so far, and what its record may still take.
struct Staged {
    buffer: TransactionBuffer<Snapshot>,
    room: RecordRoom,
}

/// A session transaction's operations resolved, in order, against one read of a database its writer then decides.
/// Each operation reads the read with the writes of the operations before it, as [`Self::read`] does.
/// Its system time stands in for the writer's: `session_ops` makes a valid-time bound at it relative.
struct WriterBatch {
    /// The read whose definitions key the rows and whose cut scopes the write's claim.
    base: Read,
    /// Taken while an operation applies, and left empty by one that fails.
    staged: Option<Staged>,
    options: SubmitOptions,
    visibility: DecisionScope,
    resolve: Arc<SqlResolve>,
    reads: Arc<ClaimReads>,
}

impl WriterBatch {
    fn open(base: Read, clock: Timestamp, options: SubmitOptions, visibility: DecisionScope, resolve: Arc<SqlResolve>) -> Result<Self> {
        let Some(observed) = step::observed_time(options.system_time, clock.0) else {
            return Err(Anomaly::from_code(crate::errors::SYSTEM_TIME, "A database's writer assigns every transaction's system time"));
        };
        let predecessor = base.snapshot().tx_basis();
        let id = super::next_provisional_id(predecessor)?;
        let system_time = assign(step::lead_limit(DEFAULT_SYSTEM_TIME_LEAD_MICROS), predecessor.map(|key| key.system_time.0), TimeReq::Observed(observed))
            .map(Timestamp).map_err(time_refusal)?;
        let buffer = TransactionBuffer::new(base.snapshot().clone(), TransactionKey { tx_id: TxId(id), system_time }, Arc::clone(&resolve.context.memory))?;
        Ok(Self { base, staged: step::initial_stage(Staged { buffer, room: RecordRoom::whole() }), options, visibility, resolve, reads: Arc::default() })
    }

    fn operation(&mut self) -> Result<OpenTransaction<'_>> {
        let Staged { buffer, room } = step::require_stage(self.staged.take()).map_err(|()| failed())?;
        let mut tx = OpenTransaction::with_buffer(self.base.clone(), buffer, room, &self.options, &self.resolve.context, self.visibility.clone());
        (tx.plans, tx.reads.claim_reads) = step::attachments(Arc::clone(&self.resolve.plans), Arc::clone(&self.reads));
        Ok(tx)
    }
}

impl Resolver for SqlResolve {
    fn open(self: Arc<Self>, base: Read, now: Timestamp, options: SubmitOptions, visibility: DecisionScope) -> Result<Box<dyn ResolutionBatch>> {
        Ok(Box::new(WriterBatch::open(base, now, options, visibility, self)?))
    }

}

#[async_trait::async_trait]
impl ResolutionBatch for WriterBatch {
    fn claim_reads(&self) -> &Arc<ClaimReads> { &self.reads }

    /// The read with the batch's writes so far: what its next operation reads.
    fn read(&self) -> Result<Read> {
        rtdb_fold_persisted::read::with_own_writes(&self.base, &self.staged.as_ref().ok_or_else(failed)?.buffer)
    }

    async fn apply(&mut self, operation: TxOp) -> Result<()> {
        let mut tx = self.operation()?;
        if rtdb_buggify::buggify!("resolve::delay_batch_operation") {
            rtdb_effects::yield_now().await;
        }
        let result = tx.apply(&operation).await;
        let staged = Staged { buffer: tx.writes.buffer, room: tx.writes.room };
        let (next, answer) = step::complete(staged, result);
        self.staged = next;
        answer
    }

    async fn apply_returning(&mut self, sql: &str, binding: &rtdb_tx_contract::values::SqlBinding, arguments: Option<&rtdb_tx_contract::values::SqlArguments>) -> Result<ReturnedRows> {
        let mut tx = self.operation()?;
        if rtdb_buggify::buggify!("resolve::delay_returning") {
            rtdb_effects::yield_now().await;
        }
        let result = tx.sql().execute_returning(super::transaction_sql::BoundSql { text: sql, binding }, arguments).await;
        let staged = Staged { buffer: tx.writes.buffer, room: tx.writes.room };
        let (next, answer) = step::complete(staged, result);
        self.staged = next;
        answer
    }

    /// The staged operations and the read evidence their writer must check.
    async fn finish(self: Box<Self>) -> Result<ResolvedWrite> {
        let base = self.base;
        let reads = self.reads;
        let Staged { buffer, .. } = self.staged.ok_or_else(failed)?;
        let judged_at = Some(buffer.tx_key().system_time);
        let staged = buffer.stage()?;
        let storage = &self.resolve.context.storage;
        let memory = &self.resolve.context.memory;
        let mut ids = BTreeMap::new();
        let mut localities = put_localities(&staged, |table| base.snapshot().placement(table).clone())?;
        for (table, iids) in unnamed_entities(&staged)? {
            reads.record_iids(&table, &iids);
            if rtdb_buggify::buggify!("resolve::delay_entity_lookup") {
                rtdb_effects::yield_now().await;
            }
            let mut admission = Admission::read(memory)?;
            let found = rtdb_fold_persisted::persisted::entities_ever(base.head(), storage, &table, &iids, &mut admission).await?;
            read_localities(&base, &self.resolve, &table, &iids, &mut admission, &mut localities).await?;
            ids.insert(table, found);
        }
        let (catalog_effects, row_effects) = session_ops(&staged, &ids, &localities)?;
        let evidence = ClaimEvidence {
            basis: base.cut().basis,
            footprint: reads.footprint(),
            binding: ClaimBinding::Unbound,
            live_at: judged_at,
            valid_at: judged_at,
        };
        Ok(ResolvedWrite::new(catalog_effects, row_effects, evidence))
    }
}

async fn read_localities(
    base: &Read, resolve: &SqlResolve, table: &TableRef, iids: &std::collections::BTreeSet<Iid>,
    admission: &mut Admission, localities: &mut BTreeMap<TableRef, BTreeMap<Iid, EntityId>>,
) -> Result<()> {
    if let Some(column) = locality_column(base, table) {
        let entities = rtdb_fold_persisted::persisted::located_entities_ever(
            base.head(), &resolve.context.storage, table, Some(column.as_str()), iids, admission,
        ).await?;
        localities.entry(table.clone()).or_default().extend(entities.into_iter()
            .filter_map(|(iid, (_, locality))| writer_batch_w50_step::located(iid, locality)));
    }
    Ok(())
}

fn locality_column(base: &Read, table: &TableRef) -> Option<String> {
    base.snapshot().row_iids(table).ok()?.locality_column().map(str::to_owned)
}

fn failed() -> Anomaly {
    Anomaly::from_code(crate::errors::SESSION_WRITE_FAILED, "An earlier operation of the transaction failed")
}
