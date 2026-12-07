use rtdb_fold_persisted::meta::FoldMetaView;
use rtdb_fold_persisted::snapshot::Snapshot;
use std::{collections::BTreeMap, sync::Arc};

use rtdb_fold_persisted::head::HeadState;
use rtdb_fold_persisted::live::TransactionBuffer;
use rtdb_fold_persisted::read::{Read, part_at, with_own_writes_over};
use rtdb_format::log_record::shard::ShardId;
use rtdb_keys::claim_reads::ClaimReads;
use rtdb_fold_persisted::table_catalog::Admission;
use {rtdb_value::{error::{Anomaly, Result}, id::TableRef, timestamp::Timestamp, position::{TransactionKey, TxId}}, rtdb_keys::claims::{ClaimEvidence, claim_scope}};

use super::{OpenTransaction, SqlResolve};
use rtdb_tx::source::Operation;
use rtdb_tx::system_time::{DEFAULT_SYSTEM_TIME_LEAD_MICROS, TimeReq, assign, time_refusal};
use crate::lower::{session_ops, unnamed_entities};
use rtdb_tx::{TxOp, transact::Op};
use rtdb_tx::transaction_api::submission::SubmitOptions;
use rtdb_tx::resolution::{ShardBase, ResolutionBatch, Resolver};

/// A session transaction's operations resolved, in order, against one read of a database its writer then decides.
/// Each operation reads the read with the writes of the operations before it, as [`Self::read`] does.
/// Its system time stands in for the writer's: `session_ops` makes a valid-time bound at it relative.
///
/// Across shards (SHARD-v1 §4, §6.2) the read is every shard's part at one version, read as one database: each
/// operation reads every part with the writes before it, each part serving the rows its shard owns. Its rows may lie on
/// several shards, and the shard writer then decides it as one cross-shard transaction.
struct WriterBatch {
    /// The read the batch resolves against: across shards, home's part at the read's version, whose definitions key its
    /// rows and whose cut scopes the batch's claim.
    base: Read,
    /// Across shards, every part of the read, `base` among them; `None` at one shard.
    shards: Option<ShardBase>,
    /// Taken while an operation applies, and left empty by one that fails.
    buffer: Option<TransactionBuffer<Snapshot>>,
    options: SubmitOptions,
    resolve: Arc<SqlResolve>,
    reads: Arc<ClaimReads>,
}

impl WriterBatch {
    fn open(base: Read, shards: Option<ShardBase>, clock: Timestamp, options: SubmitOptions, resolve: Arc<SqlResolve>) -> Result<Self> {
        if options.system_time.is_some() {
            return Err(Anomaly::unsupported("rtdb.multi/system-time", "A database's writer assigns every transaction's system time"));
        }
        let predecessor = match &shards {
            None => base.snapshot().tx_basis(),
            Some(shards) => latest_basis(shards),
        };
        let id = super::next_provisional_id(predecessor)?;
        let system_time = assign(Some(DEFAULT_SYSTEM_TIME_LEAD_MICROS), predecessor.map(|key| key.system_time.0), TimeReq::Observed(clock.0))
            .map(Timestamp).map_err(time_refusal)?;
        let buffer = TransactionBuffer::new(base.snapshot().clone(), TransactionKey { tx_id: TxId(id), system_time }, Arc::clone(&resolve.context.memory))?;
        Ok(Self { base, shards, buffer: Some(buffer), options, resolve, reads: Arc::default() })
    }
}

/// The latest transaction any part of a read across shards reads, as one key: the batch's provisional key follows it,
/// and so follows every part's last batch, in id and in time.
fn latest_basis(shards: &ShardBase) -> Option<TransactionKey> {
    shards.parts.iter().filter_map(|(_, part)| part.snapshot().tx_basis())
        .reduce(|left, right| TransactionKey { tx_id: left.tx_id.max(right.tx_id), system_time: left.system_time.max(right.system_time) })
}

/// The heads beside the base's an entity of `table` is looked up in: none at one shard, and across shards every other
/// shard's part holding the table. A row lies on one shard, and a split giver's stale copy of it names the same `_id`
/// and locality value.
fn peers<'r>(shards: Option<&'r ShardBase>, table: &TableRef) -> Vec<&'r HeadState> {
    shards.map_or_else(Vec::new, |shards| shards.parts.iter()
        .filter(|(shard, part)| *shard != ShardId::HOME && part.contains_table(table)).map(|(_, part)| part.head()).collect())
}

impl Resolver for SqlResolve {
    fn fingerprint(&self, operations: &[TxOp], options: &SubmitOptions) -> Result<[u8; 32]> {
        crate::submission_fingerprint(operations, options, &self.context.database, &self.context.memory)
    }

    fn open(self: Arc<Self>, base: Read, now: Timestamp, options: SubmitOptions) -> Result<Box<dyn ResolutionBatch>> {
        Ok(Box::new(WriterBatch::open(base, None, now, options, self)?))
    }

    fn open_across(self: Arc<Self>, shards: ShardBase, now: Timestamp, options: SubmitOptions) -> Result<Box<dyn ResolutionBatch>> {
        let home = shards.home().ok_or_else(|| Anomaly::fault("rtdb.shard/no-part",
            "A write's read across shards holds no part of home's, whose definitions key its rows"))?;
        let base = part_at(home, shards.cut)?;
        Ok(Box::new(WriterBatch::open(base, Some(shards), now, options, self)?))
    }
}

#[async_trait::async_trait]
impl ResolutionBatch for WriterBatch {
    /// The read the batch resolves against.
    fn base(&self) -> &Read { &self.base }

    fn claim_reads(&self) -> &Arc<ClaimReads> { &self.reads }

    /// The read with the batch's writes so far: what its next operation reads.
    fn read(&self) -> Result<Read> {
        rtdb_fold_persisted::read::with_own_writes(&self.base, self.buffer.as_ref().ok_or_else(failed)?)
    }

    /// Across shards, every part with the batch's writes so far over it.
    fn shard_reads(&self) -> Result<Option<ShardBase>> {
        let Some(shards) = &self.shards else { return Ok(None) };
        let buffer = self.buffer.as_ref().ok_or_else(failed)?;
        let parts = shards.parts.iter().map(|(shard, part)| Ok((*shard, with_own_writes_over(part, buffer)?))).collect::<Result<Vec<_>>>()?;
        Ok(Some(ShardBase { cut: shards.cut, placement: shards.placement.clone(), parts }))
    }

    /// The system time standing in for the writer's, which its reads take as their clock.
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
        tx.reads.shards = self.shards.clone();
        tx.apply(&Operation::Public(operation)).await?;
        self.buffer = Some(tx.writes.buffer);
        Ok(())
    }

    /// The staged operations and the read evidence their writer must check: across shards, at the read's version, which
    /// every part reads at.
    async fn stage(self: Box<Self>) -> Result<(Vec<Op>, ClaimEvidence)> {
        let base = self.base().clone();
        let reads = Arc::clone(self.claim_reads());
        let shards = self.shards.clone();
        let staged = self.buffer.ok_or_else(failed)?.stage()?;
        let storage = &self.resolve.context.storage;
        let memory = &self.resolve.context.memory;
        let (mut ids, mut localities) = (BTreeMap::new(), BTreeMap::new());
        for (table, iids) in unnamed_entities(&staged)? {
            reads.record_iids(&table, &iids);
            let mut admission = Admission::read(memory)?;
            let found = rtdb_fold_persisted::persisted::entities_ever(base.head(), storage, &table, None, &iids, &mut admission).await?;
            let (mut found, others) = (found, peers(shards.as_ref(), &table));
            for head in &others {
                for (iid, id) in rtdb_fold_persisted::persisted::entities_ever(*head, storage, &table, None, &iids, &mut admission).await? {
                    found.entry(iid).or_insert(id);
                }
            }
            // A row of a table placed by another column is erased at the place its locality value gives it (SHARD-v1 §7).
            if let Some(column) = base.snapshot().row_iids(&table).ok().and_then(|rows| rows.locality_column().map(str::to_owned)) {
                let mut located = BTreeMap::new();
                for head in std::iter::once(base.head()).chain(others.iter().copied()) {
                    let entities = rtdb_fold_persisted::persisted::located_entities_ever(
                        head, storage, &table, Some(column.as_str()), None, &iids, &mut admission,
                    ).await?;
                    for (iid, (_, locality)) in entities {
                        if let Some(locality) = locality { located.entry(iid).or_insert(locality); }
                    }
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
            scope: claim_scope(base.cut().basis),
            footprint: reads.footprint(),
        };
        Ok((ops, evidence))
    }
}

fn failed() -> Anomaly {
    Anomaly::incorrect("rtdb.multi/session-write-failed", "An earlier operation of the transaction failed")
}
