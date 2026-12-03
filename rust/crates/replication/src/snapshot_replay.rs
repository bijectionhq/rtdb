use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_format::{catalog::legacy_table_ref, envelope::{ReplicaBody, decode_replica_outcome_attempt}};
use rtdb_columnar::{MemoryBudget, MemoryReservation};
use rtdb_index::{BlockPreparation, Snapshot, StagedWrite};
use rtdb_storage::{ObjectStore, cache::BufferPool, object_store::ReadReservation};
use rtdb_types::{Anomaly, AnomalyCategory, CatalogCut, EventOp, EventPosition, Iid, PlacedReservation, PlacedTerminal, ReplicaPosition, Result, SourcePosition, TableRef, Term, Timestamp};
use tokio_util::sync::CancellationToken;

use crate::{BlockStore, NativeServingAuthority, PartitionLogs, RecoveredPartition, ReplicaRecord,
    blocks::{matches_confirmation, validate_boundary, validate_uploaded_root}, driver::{additions, artefact_entries}, serving::retained};

/// Owns the original checkpoint boundary and protected replica interval.
pub struct SnapshotReplay {
    cut: CatalogCut,
    after: ReplicaPosition,
    checkpoint: Option<crate::PublishedCheckpoint>,
    protected: rtdb_storage::log::ProtectedLogSnapshot,
    serving: Option<(Option<NativeServingAuthority>, Arc<BufferPool>)>,
}

impl SnapshotReplay {
    pub fn custody(&self) -> Option<Arc<dyn Send + Sync>> {
        self.protected.provider.as_ref().map(|owner| Arc::clone(owner) as Arc<dyn Send + Sync>)
            .or_else(|| self.protected.suffix.as_ref().map(|range| Arc::clone(&range.hold)))
    }

    pub fn provider(&self) -> Option<Arc<dyn std::any::Any + Send + Sync>> {
        self.protected.provider.clone()
    }

    pub async fn protect(
        logs: &PartitionLogs, cut: CatalogCut, checkpoint: Option<crate::PublishedCheckpoint>,
    ) -> Result<Self> {
        if cut.storage_version != logs.storage_version || cut.storage_epoch != logs.storage_epoch
            || cut.replica_epoch != logs.replica_epoch
        {
            return Err(unretained());
        }
        let after = match checkpoint {
            Some(checkpoint) if checkpoint.boundary.epoch() == cut.replica_epoch && checkpoint.root_sha256.is_some() => checkpoint.boundary,
            Some(_) => return Err(unretained()),
            None => logs.replica_floor()?,
        };
        let root = checkpoint.and_then(|checkpoint| checkpoint.root_sha256).unwrap_or([0; 32]);
        let protected = logs.protected_snapshot_range(after, cut.through, root).await?;
        Ok(Self { cut, after, checkpoint, protected, serving: None })
    }

    pub fn with_serving(mut self, authority: Option<NativeServingAuthority>, storage: Arc<BufferPool>) -> Self {
        self.serving = Some((authority, storage));
        self
    }
}

/// A target comes from the authenticated original transaction, including
/// any transaction metadata erased in that decision.
pub struct ErasureTarget {
    pub table: TableRef,
    pub iid: Iid,
    pub entity_key: Option<Box<[u8]>>,
    pub before: EventPosition,
    _reservation: Arc<MemoryReservation>,
}

/// An exact source for the survivor rewrite. The original provider hold
/// stays live while the snapshot and targets are being consumed.
pub struct SqlErasureSource {
    authenticated_head: [u8; 32],
    cut: CatalogCut,
    checkpoint: Option<crate::PublishedCheckpoint>,
    source_position: SourcePosition,
    first_marker: Option<crate::CommittedErasure>,
    targets: Vec<ErasureTarget>,
    pub(crate) custody: Arc<dyn Send + Sync>,
    snapshot: Snapshot,
    pub(crate) store: Arc<dyn ObjectStore>,
    pub(crate) memory: Arc<MemoryBudget>,
    pub(crate) fence: crate::TermFence,
    pub(crate) external_token: Option<Arc<[u8]>>,
}

impl SqlErasureSource {
    pub fn authenticated_head(&self) -> [u8; 32] { self.authenticated_head }
    pub fn cut(&self) -> CatalogCut { self.cut }
    pub fn checkpoint(&self) -> Option<crate::PublishedCheckpoint> { self.checkpoint }
    pub fn source_position(&self) -> SourcePosition { self.source_position }
    pub fn first_marker(&self) -> Option<crate::CommittedErasure> { self.first_marker }

    pub fn targets(&self) -> &[ErasureTarget] { &self.targets }
    pub fn snapshot(&self) -> &Snapshot { &self.snapshot }
}

impl RecoveredPartition {
    /// Collect every committed erase on this exact certified head, including
    /// markers that applied while the broker was closing admission.
    pub async fn replay_sql_erasure(
        &mut self, logs: &PartitionLogs, replay: SnapshotReplay, blocks: &BlockStore,
        cancellation: &CancellationToken,
    ) -> Result<SqlErasureSource> {
        let authenticated_head = replay.protected.suffix.as_ref().and_then(|range| range.authenticated_head)
            .ok_or_else(missing_erasure)?;
        let cut = replay.cut;
        let checkpoint = replay.checkpoint;
        let mut first_marker = None;
        let mut targets = Vec::new();
        let memory = logs.memory();
        let custody = self.replay_snapshot_suffix_with(logs, replay, blocks, cancellation, |position, write, committed| {
            if committed {
                let marker = erasure_targets(write, memory)?;
                if !marker.is_empty() {
                    first_marker.get_or_insert(crate::CommittedErasure { transaction: write.tx_key(), position });
                    targets.extend(marker);
                }
            }
            Ok(())
        }, true).await?.ok_or_else(missing_erasure)?;
        Ok(SqlErasureSource {
            authenticated_head, cut, checkpoint, source_position: self.progress.source_position, first_marker,
            targets, custody, snapshot: self.partition.snapshot(),
            store: Arc::clone(blocks.storage().object_store()), memory: Arc::clone(memory),
            fence: self.fence.clone(), external_token: self.progress.external_token.clone(),
        })
    }

    async fn replay_snapshot_suffix_with(
        &mut self, logs: &PartitionLogs, replay: SnapshotReplay, blocks: &BlockStore, cancellation: &CancellationToken,
        mut observe: impl FnMut(ReplicaPosition, &StagedWrite, bool) -> Result<()> + Send,
        require_complete_transactions: bool,
    ) -> Result<Option<Arc<dyn Send + Sync>>> {
        let SnapshotReplay { cut, after, checkpoint, protected, serving } = replay;
        let base = self.replica_start(logs)?;
        let loaded = self.block.as_ref().and_then(|block| Some(crate::PublishedCheckpoint {
            block: block.block_index(),
            boundary: block.boundary_replica_position()?,
            root_sha256: Some(block.publication_sha256()?),
        }));
        let coordinates = |checkpoint: crate::PublishedCheckpoint| (checkpoint.block, checkpoint.boundary);
        if base != after || loaded.map(coordinates) != checkpoint.map(coordinates)
            || !crate::catalog_cut::matches_snapshot_root(
                loaded.and_then(|loaded| loaded.root_sha256),
                checkpoint.and_then(|issued| issued.root_sha256),
            )
            || (loaded.is_none() && self.block.is_some())
        {
            return Err(unretained());
        }
        let Some(protected) = protected.suffix else {
            return if crate::catalog_cut::completes_snapshot_replay(base.0, after.0, base.0, cut.through.0, false) {
                Ok(None)
            } else {
                Err(unretained())
            };
        };
        let mut range = protected.range;
        let bound = range.allocation_bound();
        let memory = logs.memory();
        let mut serving = match serving {
            Some((authority, storage)) => retained::open(authority, self.block.as_ref(), self.partition.snapshot(), &storage, memory, cancellation).await?,
            None => None,
        };
        let mut reached = after;
        let mut slot: Option<(PlacedReservation, Term)> = None;
        let mut sealed: Option<(ReplicaRecord, BlockPreparation)> = None;
        while let Some(raw) = cancellation.run_until_cancelled(range.next(ReadReservation::new(bound, memory.reserve(bound)?)))
            .await.ok_or_else(crate::progress::cancelled)??
        {
            let offset = raw.metadata.offset;
            // Applied Arrow state may outlive the protected replay delivery.
            let record = logs.decode_detached_replica(raw)?.ok_or_else(unretained)?;
            let position = record.metadata.position;
            if reached.0.checked_add(1) != Some(position.0) || position > cut.through {
                return Err(unretained());
            }
            reached = position;
            let (_, admitted) = self.fence.admit_record(record)?;
            let Some(admitted) = admitted else { continue; };
            let record = cancellation.run_until_cancelled(admitted.resolve_payload_fresh_detached(logs))
                .await.ok_or_else(crate::progress::cancelled)??;
            let term = record.envelope.term;
            let at = record.metadata.timestamp;
            let block = self.block.as_ref();
            if let ReplicaBody::BlockUploaded(message) = &record.envelope.message
                && let Some(block) = block.filter(|block| matches_confirmation(block, message, cut.storage_version, cut.storage_epoch))
            {
                validate_uploaded_root(block, message, logs.requires_checkpoint_digest())?;
            }
            let block = block.map_or(-1, |block| block.block_index().0);
            if crate::driver::stale_replica_body(
                &record.envelope.message, self.progress.tx_id().0, self.progress.source_position.0, block, false,
            ) { continue; }
            match &record.envelope.message {
                ReplicaBody::ResolvedTx(message) => {
                    let attempt = message.placed_attempt.as_deref().map(decode_replica_outcome_attempt)
                        .transpose()?;
                    let terminal = message.placed_slot_terminal.as_deref().map(PlacedTerminal::decode).transpose()?;
                    let direct = message.checked_direct_placed_admission()?;
                    match (slot, attempt, terminal) {
                        (None, None, None) => {}
                        (None, Some(_), None) if direct.is_some() => {}
                        (Some((original, owner)), Some(attempt), Some(terminal))
                            if original.attempt == attempt && original.commitment == terminal.commitment
                                && message.tx_id == Some(attempt.position().0) && message.src_msg_id == message.tx_id
                                && ((!terminal.fenced && owner == term)
                                    || (terminal.fenced && owner < term && message.committed == Some(false))) =>
                        {
                            slot = None;
                        }
                        _ => return Err(unretained()),
                    }
                    self.apply_snapshot_transaction(message, memory, |write, committed| {
                        if let Some(serving) = &mut serving { serving.observe_classic(write, position, memory)?; }
                        observe(position, write, committed)
                    })?;
                }
                ReplicaBody::NoOp(message) => {
                    if message.serving_record.is_some() {
                        if slot.is_some() || message.placed_slot_reservation.is_some() { return Err(unretained()); }
                        if let Some(applied) = retained::apply(serving.as_mut(), message, self.partition.snapshot(),
                            self.progress.source_position, position, term, memory)?
                        {
                            if let Some((write, committed)) = applied.write {
                                observe(position, &write, committed)?;
                                self.partition.apply(&write)?;
                                self.progress.tx_key = Some(write.tx_key());
                                self.progress.latest_result = None;
                            }
                            self.advance_snapshot_source(Some(applied.source.0), false)?;
                        }
                    } else if let Some(wire) = message.placed_slot_reservation.as_deref() {
                        let reservation = PlacedReservation::decode(wire)?;
                        if slot.is_some() || message.src_msg_id.is_some()
                            || reservation.attempt.position() <= self.progress.source_position
                        {
                            return Err(unretained());
                        }
                        slot = Some((reservation, term));
                    } else {
                        self.advance_snapshot_source(message.src_msg_id, slot.is_some())?;
                    }
                }
                ReplicaBody::TriesAdded(message) => {
                    if same_storage(message.storage_version, message.storage_epoch, cut) {
                        range.admit_snapshot_files(offset)?;
                        self.partition.add_tries(&additions(&message.tries)?, at)?;
                    }
                    self.advance_snapshot_source(message.source_msg_id, slot.is_some())?;
                }
                ReplicaBody::TriesDeleted(message) => {
                    let table = legacy_table_ref(message.table_name.as_deref().unwrap_or_default())?;
                    let keys = message.trie_keys.iter().map(|key| key.parse()).collect::<Result<BTreeSet<_>>>()?;
                    self.partition.delete_tries(&BTreeMap::from([(table, keys)]));
                }
                ReplicaBody::TablesRetired(message) => {
                    let tables = message.table_names.iter().map(|name| legacy_table_ref(name)).collect::<Result<Vec<_>>>()?;
                    self.partition.retire_tables(tables, Timestamp(message.as_of_micros.unwrap_or_default()));
                }
                ReplicaBody::ArtefactsAdded(message) => {
                    if same_storage(message.storage_version, message.storage_epoch, cut)
                        && let Ok(table) = legacy_table_ref(message.table_name.as_deref().unwrap_or_default())
                    {
                        range.admit_snapshot_files(offset)?;
                        self.partition.add_artefacts_at(&table, artefact_entries(&message.entries), at);
                    }
                    self.advance_snapshot_source(message.source_msg_id, slot.is_some())?;
                }
                ReplicaBody::ArtefactsRemoved(message) => {
                    if same_storage(message.storage_version, message.storage_epoch, cut)
                        && let Ok(table) = legacy_table_ref(message.table_name.as_deref().unwrap_or_default())
                    {
                        self.partition.remove_artefacts_at(&table, artefact_entries(&message.entries), Some(position));
                    }
                    self.advance_snapshot_source(message.source_msg_id, slot.is_some())?;
                }
                ReplicaBody::BlockBoundary(message) if message.deferred_checkpoint == Some(true) => {
                    if sealed.is_some() || slot.is_some() || serving.as_ref().is_some_and(|serving| serving.holds_checkpoint())
                        || message.block_index != Some(self.partition.value().live().block_index().0)
                    {
                        return Err(unretained());
                    }
                    let prepared = self.partition.seal_block()?;
                    self.advance_snapshot_source(message.latest_processed_msg_id, false)?;
                    if let Some(token) = &message.external_source_token { self.progress.external_token = Some(token.clone().into()); }
                    sealed = Some((ReplicaRecord::clone(&record), prepared));
                }
                ReplicaBody::BlockUploaded(message) if sealed.is_some() => {
                    let (boundary, prepared) = sealed.take().ok_or_else(unretained)?;
                    if slot.is_some() || !same_storage(message.storage_version, message.storage_epoch, cut)
                        || message.block_index != Some(prepared.block_index().0)
                    {
                        return Err(unretained());
                    }
                    range.admit_snapshot_files(offset)?;
                    let (block, tables) = cancellation.run_until_cancelled(blocks.load(prepared.block_index()))
                        .await.ok_or_else(crate::progress::cancelled)??;
                    validate_boundary(&block, &prepared, &boundary)?;
                    if !matches_confirmation(&block, message, cut.storage_version, cut.storage_epoch) { return Err(unretained()); }
                    validate_uploaded_root(&block, message, true)?;
                    self.partition.adopt_sealed_block(prepared, block.clone(), &tables, &additions(&message.tries)?, at)?;
                    self.block = Some(block);
                }
                ReplicaBody::BlockBoundary(_) | ReplicaBody::BlockUploaded(_) | ReplicaBody::OversizedMessage(_) =>
                    return Err(unretained()),
            }
        }
        if (require_complete_transactions && (slot.is_some() || serving.as_ref().is_some_and(|serving| serving.holds_checkpoint())))
            || !crate::catalog_cut::completes_snapshot_replay(base.0, after.0, reached.0, cut.through.0, true)
        {
            return Err(unretained());
        }
        Ok(Some(protected.hold))
    }

    fn apply_snapshot_transaction(
        &mut self, message: &rtdb_format::log::proto::ResolvedTx, memory: &Arc<MemoryBudget>,
        observe: impl FnOnce(&StagedWrite, bool) -> Result<()>,
    ) -> Result<()> {
        let state = self.partition.value();
        let rtdb_tx::ReplayedTransaction { writes, result, source_position, .. } = rtdb_tx::decode_replica(
            message, state.live().latest_completed_tx(), state.live().block_index(), memory,
        )?;
        observe(&writes, result.committed())?;
        self.advance_snapshot_source(Some(source_position.0), false)?;
        // This workspace installs resolved row effects only. External and database
        // callbacks already ran at the original publication and do not run on queries.
        self.partition.apply(&writes)?;
        self.progress.tx_key = Some(result.tx_key());
        self.progress.external_token = message.external_source_token.clone().map(Arc::from);
        self.progress.latest_result = None;
        Ok(())
    }

    fn advance_snapshot_source(&mut self, position: Option<i64>, slot: bool) -> Result<()> {
        if let Some(position) = position.map(SourcePosition) {
            if slot || position < self.progress.source_position { return Err(unretained()); }
            self.progress.source_position = position;
        }
        Ok(())
    }
}

pub(crate) fn erasure_targets(write: &StagedWrite, memory: &Arc<MemoryBudget>) -> Result<Vec<ErasureTarget>> {
    let mut targets = Vec::new();
    for (table, write_table) in write.tables() {
        let Some(batch) = write_table.batch() else { continue; };
        for row in 0..batch.len() {
            let header = batch.header(row)?;
            if header.op != EventOp::Erase { continue; }
            let before = header.position.filter(|position| position.transaction == write.tx_key().tx_id)
                .ok_or_else(missing_erasure)?;
            let entity_key = batch.view().entity_key(row)?;
            let bytes = table.schema.len().checked_add(table.table.len())
                .and_then(|size| size.checked_add(entity_key.map_or(0, |key| key.len())))
                .and_then(|size| size.checked_add(2 * std::mem::size_of::<ErasureTarget>()))
                .ok_or_else(missing_erasure)?;
            let reservation = memory.reserve(bytes)?;
            targets.push(ErasureTarget {
                table: table.clone(),
                iid: header.iid,
                entity_key: entity_key.map(Box::<[u8]>::from),
                before,
                _reservation: reservation,
            });
        }
    }
    Ok(targets)
}

fn missing_erasure() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb/erasure-transaction-unretained",
        "The exact committed erasure is outside the protected replay interval or has no positioned effects")
}

fn same_storage(version: Option<i32>, epoch: Option<i32>, cut: CatalogCut) -> bool {
    version == Some(cut.storage_version.0) && epoch.unwrap_or_default() == cut.storage_epoch.0
}

fn unretained() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb/snapshot-unretained", "The original snapshot suffix cannot be reconstructed")
}


#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_columnar::MemoryBudget;
    use rtdb_format::log::proto;
    use rtdb_storage::{cache::BufferPool, MemoryStore};
    use rtdb_types::TxId;

    #[test]
    fn recovery_empty_replay_keeps_the_source_floor_without_an_ambient_clock() -> Result<()> {
        let memory = MemoryBudget::new(1 << 20);
        let store = Arc::new(MemoryStore::default());
        let cache = Arc::new(BufferPool::new(store.clone(), 1 << 20));
        let blocks = BlockStore::new(store, cache, memory, 1 << 20)?;
        let floor = SourcePosition::from_epoch_offset(rtdb_types::StorageEpoch(1), -1)?;
        let empty = blocks.empty_replay_base(Default::default(), floor)?;
        assert_eq!(empty.progress.source_position, floor);
        assert!(empty.block.is_none());
        assert!(empty.partition.value().live().latest_completed_tx().is_none());

        for time in [Timestamp(i64::MIN), Timestamp(i64::MAX)] {
            let legacy = blocks.empty_snapshot_base(Default::default(), floor, time)?;
            assert_eq!(legacy.progress.source_position, floor);
            assert!(legacy.block.is_none());
            assert!(legacy.partition.value().live().latest_completed_tx().is_none());
        }
        Ok(())
    }

    #[tokio::test]
    async fn protected_replay_admits_the_exact_assets_of_a_crossed_deferred_checkpoint() -> Result<()> {
        use rtdb_format::{envelope::ReplicaEnvelope, keys::CURRENT_STORAGE_VERSION};
        use rtdb_storage::log::{LogMetadata, LogOffset, LogRange, LogRecord, MemoryLog,
            ProtectedLogRange, ProtectedLogSnapshot};
        use rtdb_types::{BlockIndex, StorageEpoch, TermSequence};

        struct HeldRange {
            records: std::collections::VecDeque<LogRecord>,
            admitted: Arc<parking_lot::Mutex<Vec<LogOffset>>>,
            delivered: Option<LogOffset>,
        }
        #[async_trait::async_trait]
        impl LogRange for HeldRange {
            fn allocation_bound(&self) -> usize { 4096 }
            async fn next(&mut self, reservation: ReadReservation) -> rtdb_storage::Result<Option<LogRecord>> {
                let record = self.records.pop_front();
                self.delivered = record.as_ref().map(|record| record.metadata.offset);
                record.map(|record| record.retain(reservation)).transpose()
            }
            fn admit_snapshot_files(&mut self, position: LogOffset) -> rtdb_storage::Result<()> {
                assert_eq!(self.delivered.take(), Some(position));
                self.admitted.lock().push(position);
                Ok(())
            }
        }

        let memory = MemoryBudget::new(1 << 26);
        let store = Arc::new(MemoryStore::default());
        let cache = Arc::new(BufferPool::new(store.clone(), 1 << 20));
        let blocks = BlockStore::new(store.clone(), Arc::clone(&cache), Arc::clone(&memory), 1 << 20)?;
        let logs = PartitionLogs::new(Arc::new(MemoryLog::new(4096)), Arc::new(MemoryLog::new(4096)),
            StorageEpoch(0), StorageEpoch(0), CURRENT_STORAGE_VERSION, StorageEpoch(0), store, cache, Arc::clone(&memory))?;
        let record = |at: i64, message| LogRecord::new(LogMetadata { offset: LogOffset(at), timestamp: Timestamp(at + 100) },
            ReplicaEnvelope { term: Term(1), term_sequence: Some(TermSequence(at)), message }.encode().into());
        let transaction = |position| proto::ResolvedTx { tx_id: Some(position), src_msg_id: Some(position),
            system_time_micros: Some(100 + position), committed: Some(true), ..Default::default() };
        let boundary = record(1, ReplicaBody::BlockBoundary(proto::BlockBoundary {
            block_index: Some(0), latest_processed_msg_id: Some(0), deferred_checkpoint: Some(true), ..Default::default()
        }));
        let mut writer = blocks.empty_replay_base(Default::default(), SourcePosition(-1))?;
        writer.apply_snapshot_transaction(&transaction(0), &memory, |_, _| Ok(()))?;
        let captured = writer.partition.prepare_block()?;
        let boundary_record = logs.decode_replica(boundary.clone())?.unwrap();
        let produced = blocks.produce(&captured, &boundary_record, BTreeMap::new()).await?;
        let upload = record(3, ReplicaBody::BlockUploaded(proto::BlockUploaded {
            storage_version: Some(CURRENT_STORAGE_VERSION.0), storage_epoch: Some(0), block_index: Some(0), latest_processed_msg_id: Some(0),
            catalog_sha256: Some(produced.catalog.publication_sha256().unwrap().to_vec()), ..Default::default()
        }));
        let cut = CatalogCut { storage_version: CURRENT_STORAGE_VERSION, storage_epoch: StorageEpoch(0),
            replica_epoch: StorageEpoch(0), through: ReplicaPosition(4) };
        let admitted = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let replay = SnapshotReplay { cut, after: ReplicaPosition(-1), checkpoint: None, serving: None,
            protected: ProtectedLogSnapshot { provider: None, suffix: Some(ProtectedLogRange {
                authenticated_head: Some([1; 32]), hold: Arc::new(()), range: Box::new(HeldRange {
                    records: [record(0, ReplicaBody::ResolvedTx(transaction(0))), boundary,
                        record(2, ReplicaBody::ResolvedTx(transaction(1))), upload,
                        record(4, ReplicaBody::ResolvedTx(transaction(2)))].into(),
                    admitted: Arc::clone(&admitted), delivered: None,
                }),
            }) },
        };
        let mut recovered = blocks.empty_replay_base(Default::default(), SourcePosition(-1))?;
        let source = recovered.replay_sql_erasure(&logs, replay, &blocks, &CancellationToken::new()).await?;
        assert_eq!(*admitted.lock(), vec![LogOffset(3)]);
        assert_eq!(source.snapshot().block_index(), BlockIndex(1));
        assert_eq!(source.snapshot().table_catalog().block_index(), Some(BlockIndex(0)));
        assert_eq!(source.snapshot().tx_basis().unwrap().tx_id, TxId(2));
        assert_eq!(source.source_position(), SourcePosition(2));
        Ok(())
    }

    #[tokio::test]
    async fn survivor_checkpoint_matches_the_exact_head_event_and_member_sets() -> Result<()> {
        use rtdb_format::{
            catalog::{BlockCatalog, CheckpointContents, TableBlock, publication_digest},
            data::{EventBatch, StoredOperation},
            ipc::ArrowFile,
            keys::{CURRENT_STORAGE_VERSION, TrieKey, block_key},
        };
        use rtdb_index::TransactionBuffer;
        use rtdb_storage::ObjectKey;
        use rtdb_types::{EntityId, Interval, StorageEpoch, StructFields, TransactionKey, Value};
        use std::io::Cursor;

        let memory = MemoryBudget::new(64 << 20);
        let store = Arc::new(MemoryStore::default());
        let cache = Arc::new(BufferPool::new(store.clone(), 1 << 20));
        let blocks = crate::BlockStore::new(store.clone(), cache, Arc::clone(&memory), 1 << 20)?;
        let config = rtdb_trie::TrieConfig::default();
        let empty = blocks.empty_replay_base(config.clone(), SourcePosition(-1))?;
        let table = TableRef::new("public", "orders");
        let put = |partition: &RecoveredPartition, tx, id| -> Result<rtdb_types::EventOrigin> {
            let key = TransactionKey { tx_id: TxId(tx), system_time: Timestamp(tx) };
            let mut write = TransactionBuffer::new(partition.partition.snapshot(), key, Arc::clone(&memory))?;
            write.put(table.clone(), StructFields::from([
                ("_id".into(), Value::I64(id)), ("v".into(), Value::I64(tx)),
            ]), Interval::ALL)?;
            let write = write.stage()?.assign_event_origins(&memory)?;
            let batch = write.tables()[&table].batch().unwrap();
            let origin = batch.view().origin(0)?.unwrap();
            partition.partition.apply(&write)?;
            Ok(origin)
        };
        let cancellation = CancellationToken::new();
        let source = |partition: &RecoveredPartition, head, checkpoint, targets| SqlErasureSource {
            authenticated_head: [head as u8; 32],
            cut: CatalogCut {
                storage_version: CURRENT_STORAGE_VERSION,
                storage_epoch: StorageEpoch(0),
                replica_epoch: StorageEpoch(0),
                through: ReplicaPosition(head),
            },
            checkpoint,
            source_position: SourcePosition(head),
            first_marker: None,
            targets,
            custody: Arc::new(()),
            snapshot: partition.partition.snapshot(),
            store: store.clone(),
            memory: memory.clone(),
            fence: partition.fence.clone(),
            external_token: None,
        };

        put(&empty, 1, 10)?;
        let independent = put(&empty, 2, 20)?;
        let persisted = put(&empty, 3, 30)?;
        let base = source(&empty, 3, None, Vec::new())
            .build_survivor(16 << 20, &cancellation).await?;
        let old_members = base.store().list(None).await?;
        for member in &old_members {
            let bytes = base.store().get(&member.key).await?;
            store.put(&member.key, bytes).await?;
        }
        let base_key = ObjectKey::new(block_key(base.catalog.block_index())?)?;
        let checkpoint = crate::PublishedCheckpoint {
            block: base.catalog.block_index(),
            boundary: ReplicaPosition(3),
            root_sha256: Some(publication_digest(&store.get(&base_key).await?)),
        };
        let recovered = blocks.recover(config, SourcePosition(-1), Timestamp(0),
            crate::BlockDiscovery::AtErasure(checkpoint)).await?;
        assert!(!recovered.partition.snapshot().trie_entries(&table).is_empty());

        let mut write = TransactionBuffer::new(recovered.partition.snapshot(),
            TransactionKey { tx_id: TxId(4), system_time: Timestamp(4) }, Arc::clone(&memory))?;
        write.erase(table.clone(), &EntityId::Integer(10))?;
        let write = write.stage()?.assign_event_origins(&memory)?;
        let targets = erasure_targets(&write, &memory)?;
        let marker_origin = write.tables()[&table].batch().unwrap().view().origin(0)?.unwrap();
        recovered.partition.apply(&write)?;
        let later = put(&recovered, 5, 10)?;
        let exact = source(&recovered, 5, Some(checkpoint), targets);
        put(&recovered, 6, 60)?;

        let output = exact.build_survivor(16 << 20, &cancellation).await?;
        let block = output.catalog.block_index();
        let root = ObjectKey::new(block_key(block)?)?;
        let catalog = BlockCatalog::decode(&output.store().get(&root).await?)?;
        assert_eq!(catalog.boundary_replica_position(), Some(ReplicaPosition(5)));
        assert_eq!(catalog.as_proto().latest_completed_tx.as_ref().unwrap().tx_id, Some(5));
        let mut declared = BTreeSet::from([root.as_str().to_owned()]);
        let mut events = BTreeMap::new();
        for entry in catalog.table_entries()? {
            let table_key = ObjectKey::new(entry.slug.block_key(block)?)?;
            let bytes = output.store().get(&table_key).await?;
            assert!(catalog.matches_table_block(entry.oid, &publication_digest(&bytes)));
            declared.insert(table_key.as_str().to_owned());
            let metadata = TableBlock::decode(&bytes)?;
            declared.extend(metadata.checkpoint_trie_files(&entry, CheckpointContents::Replay)?);
            if entry.table != table {
                assert_eq!(metadata.row_count(), 0);
                continue;
            }
            assert_eq!(metadata.row_count(), 4);
            let trie = TrieKey::l0(block)?;
            let bytes = output.store().get(&ObjectKey::new(entry.slug.data_key(&trie))?).await?;
            let mut data = ArrowFile::from_reader(Cursor::new(bytes), None)?;
            for page in 0..data.page_count() {
                let batch = EventBatch::new(data.read_page(page)?)?;
                for row in 0..batch.len() {
                    let event = batch.read_event(row)?;
                    assert!(events.insert(event.position.unwrap(), (event.origin, event.iid, event.operation)).is_none());
                }
            }
        }

        let put_event = |id, tx| StoredOperation::Put(StructFields::from([
            ("_id".into(), Value::I64(id)), ("v".into(), Value::I64(tx)),
        ]));
        let coordinate = |tx| EventPosition { transaction: TxId(tx), ordinal: 0 };
        let iid = |id| EntityId::Integer(id).iid();
        assert_eq!(events, BTreeMap::from([
            (coordinate(2), (Some(independent), iid(20), put_event(20, 2))),
            (coordinate(3), (Some(persisted), iid(30), put_event(30, 3))),
            (coordinate(4), (Some(marker_origin), iid(10), StoredOperation::Erase)),
            (coordinate(5), (Some(later), iid(10), put_event(10, 5))),
        ]));
        let written = output.store().list(None).await?.into_iter()
            .map(|member| member.key.as_str().to_owned()).collect::<BTreeSet<_>>();
        assert_eq!(declared, written);
        assert!(old_members.iter().all(|member| !declared.contains(member.key.as_str())));
        Ok(())
    }

    #[test]
    fn snapshot_replay_keeps_order_across_tied_history_times() -> Result<()> {
        let memory = MemoryBudget::new(1 << 20);
        let store = Arc::new(MemoryStore::default());
        let storage = Arc::new(BufferPool::new(store.clone(), 1 << 20));
        let blocks = crate::BlockStore::new(store, storage, Arc::clone(&memory), 1 << 20)?;
        let mut recovered = blocks.empty_replay_base(Default::default(), SourcePosition(-1))?;
        let record = |position| proto::ResolvedTx {
            tx_id: Some(position), src_msg_id: Some(position), system_time_micros: Some(22),
            committed: Some(true), ..Default::default()
        };
        recovered.apply_snapshot_transaction(&record(4), &memory, |_, _| Ok(()))?;
        let original = recovered.partition.snapshot();
        recovered.apply_snapshot_transaction(&record(6), &memory, |_, _| Ok(()))?;
        let later = recovered.partition.snapshot();
        assert_eq!(original.tx_basis().unwrap().tx_id, TxId(4));
        assert_eq!(later.tx_basis().unwrap().tx_id, TxId(6));
        assert_eq!(original.tx_basis().unwrap().system_time, later.tx_basis().unwrap().system_time);
        assert!(recovered.apply_snapshot_transaction(&record(5), &memory, |_, _| Ok(())).is_err());
        Ok(())
    }
}
