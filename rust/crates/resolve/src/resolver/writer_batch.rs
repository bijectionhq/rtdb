use rtdb_fold_persisted::meta::FoldMetaView;
use rtdb_fold_persisted::snapshot::Snapshot;
use std::{collections::BTreeMap, sync::Arc};

use rtdb_fold_persisted::live::TransactionBuffer;
use rtdb_fold_persisted::read::Read;
use rtdb_fold_persisted::table_catalog::Admission;
use rtdb_keys::claim_reads::ClaimReads;
use rtdb_keys::claims::{ClaimBinding, ClaimEvidence};
use rtdb_value::{
    error::{Anomaly, Result},
    id::TableRef,
    position::{TransactionKey, TxId},
    timestamp::Timestamp,
};

use super::{OpenTransaction, SqlResolve};
use crate::lower::{session_ops, unnamed_entities};
use rtdb_tx::resolution::{ResolutionBatch, Resolver};
use rtdb_tx::source::Operation;
use rtdb_tx::system_time::{DEFAULT_SYSTEM_TIME_LEAD_MICROS, TimeReq, assign, time_refusal};
use rtdb_tx::transaction_api::submission::SubmitOptions;
use rtdb_tx::{TxOp, transact::Op};

/// A session transaction's operations resolved, in order, against one read of a database its writer then decides.
/// Each operation reads the read with the writes of the operations before it, as [`Self::read`] does.
/// Its system time stands in for the writer's: `session_ops` makes a valid-time bound at it relative.
struct WriterBatch {
    base: Read,
    /// Taken while an operation applies, and left empty by one that fails.
    buffer: Option<TransactionBuffer<Snapshot>>,
    options: SubmitOptions,
    resolve: Arc<SqlResolve>,
    reads: Arc<ClaimReads>,
}

impl WriterBatch {
    fn open(base: Read, clock: Timestamp, options: SubmitOptions, resolve: Arc<SqlResolve>) -> Result<Self> {
        if options.system_time.is_some() {
            return Err(Anomaly::unsupported("rtdb.multi/system-time", "A database's writer assigns every transaction's system time"));
        }
        let predecessor = base.snapshot().tx_basis();
        let id = super::next_provisional_id(predecessor)?;
        let system_time = assign(Some(DEFAULT_SYSTEM_TIME_LEAD_MICROS), predecessor.map(|key| key.system_time.0), TimeReq::Observed(clock.0))
            .map(Timestamp).map_err(time_refusal)?;
        let buffer = TransactionBuffer::new(base.snapshot().clone(), TransactionKey { tx_id: TxId(id), system_time }, Arc::clone(&resolve.context.memory))?;
        Ok(Self { base, buffer: Some(buffer), options, resolve, reads: Arc::default() })
    }
}

impl Resolver for SqlResolve {
    fn fingerprint(&self, operations: &[TxOp], options: &SubmitOptions) -> Result<[u8; 32]> {
        crate::submission_fingerprint(operations, options, &self.context.database, &self.context.memory)
    }

    fn open(self: Arc<Self>, base: Read, now: Timestamp, options: SubmitOptions) -> Result<Box<dyn ResolutionBatch>> {
        Ok(Box::new(WriterBatch::open(base, now, options, self)?))
    }
}

#[async_trait::async_trait]
impl ResolutionBatch for WriterBatch {
    fn base(&self) -> &Read { &self.base }

    fn claim_reads(&self) -> &Arc<ClaimReads> { &self.reads }

    fn read(&self) -> Result<Read> {
        rtdb_fold_persisted::read::with_own_writes(&self.base, self.buffer.as_ref().ok_or_else(failed)?)
    }

    fn system_time(&self) -> Result<Timestamp> {
        self.buffer.as_ref().map(|buffer| buffer.tx_key().system_time).ok_or_else(failed)
    }

    async fn apply(&mut self, operation: TxOp) -> Result<()> {
        if !matches!(operation, TxOp::Sql { .. } | TxOp::SqlBytes { .. } | TxOp::InsertDocs { .. } | TxOp::PutDocs { .. }
            | TxOp::PutArrowDocs { .. } | TxOp::WriteArrowDocs { .. } | TxOp::PatchDocs { .. } | TxOp::DeleteDocs { .. }
            | TxOp::EraseDocs { .. })
        {
            return Err(Anomaly::unsupported("rtdb.multi/session-operation", "The operation is not served by a database's writer"));
        }
        let buffer = self.buffer.take().ok_or_else(failed)?;
        let mut tx = OpenTransaction::with_buffer(self.base.clone(), buffer, &self.options, &self.resolve.context);
        tx.plans = Some(Arc::clone(&self.resolve.plans));
        tx.reads.claim_reads = Some(Arc::clone(&self.reads));
        tx.apply(&Operation::Public(operation)).await?;
        self.buffer = Some(tx.writes.buffer);
        Ok(())
    }

    async fn stage(self: Box<Self>) -> Result<(Vec<Op>, ClaimEvidence)> {
        let base = self.base().clone();
        let reads = Arc::clone(self.claim_reads());
        let staged = self.buffer.ok_or_else(failed)?.stage()?;
        let storage = &self.resolve.context.storage;
        let memory = &self.resolve.context.memory;
        let (mut ids, mut localities) = (BTreeMap::new(), BTreeMap::new());
        for (table, iids) in unnamed_entities(&staged)? {
            reads.record_iids(&table, &iids);
            let mut admission = Admission::read(memory)?;
            let found = rtdb_fold_persisted::persisted::entities_ever(base.head(), storage, &table, None, &iids, &mut admission).await?;
            if let Some(column) = base.snapshot().row_iids(&table).ok().and_then(|rows| rows.locality_column().map(str::to_owned)) {
                let mut located = BTreeMap::new();
                let entities = rtdb_fold_persisted::persisted::located_entities_ever(
                    base.head(), storage, &table, Some(column.as_str()), None, &iids, &mut admission,
                ).await?;
                for (iid, (_, locality)) in entities {
                    if let Some(locality) = locality { located.entry(iid).or_insert(locality); }
                }
                localities.insert(table.clone(), located);
            }
            ids.insert(table, found);
        }
        let meta = &base.head().meta;
        let index_tables: BTreeMap<&str, &TableRef> = meta.tables(meta.head().basis)
            .flat_map(|(table, definition)| definition.indexes.keys().chain(definition.ranked_indexes.keys()).map(move |name| (name.as_str(), table)))
            .collect();
        let ops = session_ops(&staged, &ids, &localities, |name| index_tables.get(name).map(|table| (*table).clone()))?;
        let evidence = ClaimEvidence {
            basis: base.cut().basis,
            footprint: reads.footprint(),
            binding: ClaimBinding::Unbound,
        };
        Ok((ops, evidence))
    }
}

fn failed() -> Anomaly {
    Anomaly::incorrect("rtdb.multi/session-write-failed", "An earlier operation of the transaction failed")
}
