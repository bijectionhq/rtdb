use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::sync::Arc;

use bytes::Bytes;
use futures::future::BoxFuture;
use rtdb_columnar::{MemoryBudget, MemoryReservation};
use rtdb_format::{block::proto as block_pb, catalog::{BlockCatalog, CheckpointContents, TableBlock, legacy_table_ref}, database::proto::DatabaseConfig, envelope::ReplicaBody, ipc::{ArrowFileBuffer, ArrowFileEncoder, ArrowFileWriter, PreparedArrowPage}, keys::{block_index_from_key, block_key, TrieKey}, log::proto, metadata::MetadataBuilder};
use rtdb_format::page_directory::PageDirectory;
use rtdb_index::{BlockPages, BlockPreparation, CatalogTrie, PartitionState, PartitionValue, PreparedLiveTable, PreparedPages, TableCatalog, TrieCatalog};
use rtdb_format::journal::{ObjectId, ObjectKind};
use rtdb_storage::{IoRegion, ObjectKey, ObjectStore, cache::BufferPool};
use rtdb_store::Reachability;
use rtdb_trie::{TrieConfig, TrieNode};
use rtdb_types::{Anomaly, BlockIndex, ReplicaPosition, Result, SourcePosition, StorageEpoch, StorageVersion, Timestamp};
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

mod segment_workers;

use segment_workers::{MAX_WORKERS, SegmentStaging};
#[cfg(feature = "checkpoint-bench")]
use segment_workers::{SegmentWorkerPool, configured_pool_size};
use crate::checkpoint_bench::{BlockProbe, CatalogProbe, Mark, PrimaryPhase, PrimaryProbe};
#[cfg(feature = "checkpoint-bench")]
use crate::checkpoint_bench::{BuildTiming, PageDirectoryMode, page_directory_mode};
use crate::logs::PartitionReplay;
use crate::serving::{ServingCheckpoint, ServingCheckpointSeal};
use crate::{AppliedProgress, PartitionLogs, ReplicaRecord, TermFence};

pub struct RecoveredPartition {
    pub partition: Arc<PartitionState>,
    pub block: Option<BlockCatalog>,
    pub progress: AppliedProgress,
    pub fence: TermFence,
    pub(crate) compaction_replay_cutoff: Option<ReplicaPosition>,
    refresh_allowed: bool,
    erasure_checkpoint: bool,
    published_checkpoint: Option<PublishedCheckpoint>,
    replay_tail: Option<PreparedReplay>,
    table_blocks: BTreeMap<rtdb_types::TableRef, TableBlock>,
}
struct PreparedReplay {
    logs: Arc<PartitionLogs>,
    after: ReplicaPosition,
    tail: PartitionReplay,
}

impl RecoveredPartition {
    /// Applies an authenticated inline resolved transaction to this private
    /// recovered partition without running live database or storage effects.
    pub fn apply_archived_transaction(
        &mut self, message: &proto::ResolvedTx, memory: &Arc<MemoryBudget>,
    ) -> Result<()> {
        self.apply_archived_transaction_with(message, memory, |_| Ok(()))
    }

    pub(crate) fn apply_archived_transaction_with(
        &mut self, message: &proto::ResolvedTx, memory: &Arc<MemoryBudget>, observe: impl FnOnce(&rtdb_index::StagedWrite) -> Result<()>,
    ) -> Result<()> {
        self.apply_archive(message, memory, rtdb_tx::decode_replica, observe)
    }

    /// Apply a business projection authenticated by a held-world manifest.
    pub fn apply_held_transaction(
        &mut self, message: &proto::ResolvedTx, memory: &Arc<MemoryBudget>,
    ) -> Result<()> {
        self.apply_archive(message, memory, rtdb_tx::decode_held_replica, |_| Ok(()))
    }

    fn apply_archive(
        &mut self, message: &proto::ResolvedTx, memory: &Arc<MemoryBudget>,
        decode: impl FnOnce(&proto::ResolvedTx, Option<rtdb_types::TransactionKey>, BlockIndex, &Arc<MemoryBudget>) -> Result<rtdb_tx::ReplayedTransaction>,
        observe: impl FnOnce(&rtdb_index::StagedWrite) -> Result<()>,
    ) -> Result<()> {
        let source = message.src_msg_id.map(SourcePosition).ok_or_else(|| invalid("Archived transaction has no source position"))?;
        if message.db_op.is_some() || message.external_source_token.is_some() || source <= self.progress.source_position {
            return Err(invalid("Archived transaction has unsupported effects or source order"));
        }
        let value = self.partition.value();
        let latest = value.live().latest_completed_tx();
        let rtdb_tx::ReplayedTransaction { writes, result, .. } =
            decode(message, latest, value.live().block_index(), memory)?;
        if latest.is_some_and(|previous| result.tx_key().tx_id <= previous.tx_id
            || result.tx_key().system_time < previous.system_time)
        {
            return Err(invalid("Archived transaction regressed its basis"));
        }
        self.partition.apply(&writes)?;
        observe(&writes)?;
        self.progress.source_position = source;
        self.progress.tx_key = Some(result.tx_key());
        self.progress.latest_result = None;
        Ok(())
    }

    pub(crate) fn take_replay_tail(&mut self, logs: &Arc<PartitionLogs>, after: ReplicaPosition) -> Result<Option<PartitionReplay>> {
        let Some(prepared) = self.replay_tail.take() else { return Ok(None); };
        if !Arc::ptr_eq(&prepared.logs, logs) || prepared.after != after {
            return Err(invalid("The prepared replica cursor belongs to a different log or checkpoint boundary"));
        }
        Ok(Some(prepared.tail))
    }

    /// Selects initial source progress for the configured log epoch while retaining persisted identities.
    pub fn with_source_floor(mut self, source_floor: SourcePosition) -> Self {
        self.progress.source_position = self.progress.source_position.max(source_floor);
        self
    }

    pub(crate) fn replica_start(&self, logs: &PartitionLogs) -> Result<ReplicaPosition> {
        Ok(self.block.as_ref().and_then(BlockCatalog::boundary_replica_position).unwrap_or(logs.replica_floor()?))
    }

    pub(crate) fn allows_catalog_cut_tracking(&self) -> bool {
        self.refresh_allowed || self.published_checkpoint.is_some_and(|checkpoint| checkpoint.root_sha256.is_some())
    }

    pub(crate) fn confirmation(&self, replica_epoch: StorageEpoch, storage_version: StorageVersion, storage_epoch: StorageEpoch, memory: &Arc<MemoryBudget>) -> Result<Option<RecoveredBlockConfirmation>> {
        if self.erasure_checkpoint { return Ok(None); }
        let Some(catalog) = &self.block else { return Ok(None); };
        let Some(boundary) = catalog.boundary_replica_position() else { return Ok(None); };
        if boundary.after_offset(replica_epoch) < 0 { return Ok(None); }

        RecoveredBlockConfirmation::new(catalog.clone(), &self.table_blocks, storage_version, storage_epoch, memory).map(Some)
    }
}

pub(crate) struct RecoveredBlockConfirmation {
    pub catalog: BlockCatalog,
    pub body: ReplicaBody,
    _reservation: Arc<MemoryReservation>,
}

impl RecoveredBlockConfirmation {
    fn new(catalog: BlockCatalog, table_blocks: &BTreeMap<rtdb_types::TableRef, TableBlock>, storage_version: StorageVersion, storage_epoch: StorageEpoch, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let key = TrieKey::l0(catalog.block_index())?.to_string();
        let token_bytes = catalog.external_source_token().map_or(0, <[u8]>::len);
        let bytes = table_blocks.iter().try_fold(token_bytes, |bytes, (table, block)| {
            let names = table.schema.len().checked_add(table.table.len())?.checked_add(1024)?;
            let bytes = block.as_proto().search_runs.iter().filter(|run| run.blocks == [catalog.block_index().0])
                .try_fold(bytes, |bytes, run| bytes.checked_add(run.encoded_size())?.checked_add(1024))?;
            let wire = block.as_proto();
            let bytes = if let Some(root) = wire.entity_directory.as_ref().filter(|root| root.through_block() == catalog.block_index().0) {
                let previous = wire.retired_entity_directories.iter().max_by_key(|root| root.through_block());
                bytes.checked_add(root.encoded_size())?.checked_add(previous.map_or(0, |root| root.root().len()))?.checked_add(256)?
            } else { bytes };
            l0_details(block, &key).try_fold(bytes, |bytes, detail| {
                bytes.checked_add(names)?.checked_add(detail.encoded_size())
            })
        }).and_then(|bytes| bytes.checked_mul(4)).and_then(|bytes| bytes.checked_add(8192))
            .ok_or_else(|| invalid("Recovered block notification exceeds addressable memory"))?;
        let reservation = memory.reserve(bytes)?;
        let tries = l0_tries(catalog.block_index(), table_blocks)?;
        let upload = proto::BlockUploaded {
            storage_version: Some(storage_version.0), storage_epoch: Some(storage_epoch.0), block_index: Some(catalog.block_index().0),
            latest_processed_msg_id: catalog.as_proto().latest_processed_msg_id,
            external_source_token: catalog.external_source_token().map(<[u8]>::to_vec),
            catalog_sha256: Some(checkpoint_digest(&catalog)?.to_vec()),
            tries: tries.iter().flat_map(|(table, tries)| tries.iter().map(|trie| trie.to_proto(table))).collect(),
            naming_epoch: uploaded_naming_epoch(&catalog),
        };
        Ok(Self { catalog, body: ReplicaBody::BlockUploaded(upload), _reservation: reservation })
    }

    pub(crate) fn matches(&self, record: &ReplicaRecord, required: bool) -> Result<bool> {
        let (ReplicaBody::BlockUploaded(expected), ReplicaBody::BlockUploaded(observed)) = (&self.body, &record.envelope.message) else { return Ok(false); };
        let follows_boundary = self.catalog.boundary_replica_position().is_some_and(|boundary| record.metadata.position > boundary);
        if !follows_boundary || !matches_confirmation(&self.catalog, observed,
            StorageVersion(expected.storage_version.unwrap_or_default()), StorageEpoch(expected.storage_epoch.unwrap_or_default())) {
            return Ok(false);
        }
        validate_uploaded_root(&self.catalog, observed, required)?;
        Ok(true)
    }
}

pub(crate) struct HistoricalCatalog {
    pub catalog: BlockCatalog,
    pub boundary: ReplicaPosition,
    pub confirmed: bool,
    _reservation: Arc<MemoryReservation>,
}

pub(crate) fn matches_confirmation(catalog: &BlockCatalog, upload: &proto::BlockUploaded, storage_version: StorageVersion, storage_epoch: StorageEpoch) -> bool {
    upload.storage_version == Some(storage_version.0)
        && upload.storage_epoch.unwrap_or_default() == storage_epoch.0
        && upload.block_index == Some(catalog.block_index().0)
        && upload.latest_processed_msg_id == catalog.as_proto().latest_processed_msg_id
        && upload.external_source_token.as_deref() == catalog.external_source_token()
}

/// Recorded only once a compactor reset or recovery has started a later epoch, which XTDB cannot read.
pub(crate) fn uploaded_naming_epoch(catalog: &BlockCatalog) -> Option<i64> {
    i64::try_from(catalog.naming_epoch()).ok().filter(|epoch| *epoch > 0)
}

pub(crate) fn checkpoint_digest(catalog: &BlockCatalog) -> Result<[u8; 32]> {
    catalog.publication_sha256().ok_or_else(|| invalid("The block catalog has no exact published encoding"))
}

pub(crate) fn validate_uploaded_root(catalog: &BlockCatalog, upload: &proto::BlockUploaded, required: bool) -> Result<()> {
    match upload.catalog_sha256.as_deref() {
        Some(chosen) if <[u8; 32]>::try_from(chosen).is_ok_and(|root| catalog.matches_checkpoint_root(root, required)) => Ok(()),
        None if !required => Ok(()),
        _ => Err(Anomaly::fault("rtdb.replication/checkpoint-digest", "The accepted upload does not certify the exact stored catalog")),
    }
}

pub(crate) fn matches_catalog_boundary(catalog: &BlockCatalog, record: &ReplicaRecord) -> bool {
    let ReplicaBody::BlockBoundary(boundary) = &record.envelope.message else { return false; };
    catalog.boundary_replica_position() == Some(record.metadata.position)
        && catalog.boundary_term() == record.envelope.term
        && catalog.boundary_term_sequence() == record.envelope.term_sequence
        && boundary.block_index == Some(catalog.block_index().0)
        && boundary.latest_processed_msg_id == catalog.as_proto().latest_processed_msg_id
        && boundary.external_source_token.as_deref() == catalog.external_source_token()
}

#[derive(Clone, Debug)]
pub struct ProducedBlock {
    pub catalog: BlockCatalog,
    pub tries: BTreeMap<rtdb_types::TableRef, Vec<CatalogTrie>>,
}

/// The block and replica position admitted together by the serving directory.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PublishedCheckpoint {
    pub block: BlockIndex,
    pub boundary: ReplicaPosition,
    pub root_sha256: Option<[u8; 32]>,
}

impl PublishedCheckpoint {
    fn accepts(self, block: &BlockCatalog) -> bool {
        let loaded = block.boundary_replica_position()
            .map(|position| position.after_offset(self.boundary.epoch()))
            .filter(|offset| *offset >= 0);
        crate::checkpoint_discovery::accepts_published_checkpoint(
            self.block.0, self.boundary.after_offset(self.boundary.epoch()), block.block_index().0, loaded,
        )
    }
}

/// How recovery finds a partition's latest block.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum BlockDiscovery {
    /// Lists the block catalogs.
    #[default]
    List,
    /// Probes forward from a known block, one head per block.
    /// Listing handles a missing hint or refreshes discovery after a missing metadata read.
    From(BlockIndex),
    /// A published and admitted lower bound in one replica journal.
    FromPublished(PublishedCheckpoint),
    /// A restored serving generation requires its archived checkpoint and suppresses
    /// physical compaction effects from the sealed history preceding restoration.
    FromRestored { checkpoint: BlockIndex, compaction_cutoff: ReplicaPosition, root_sha256: Option<[u8; 32]> },
    /// Recovers exactly this block, for a reader of the state as of it.
    At(BlockIndex),
    /// Recovers exactly the block and journal boundary admitted by the directory.
    AtPublished(PublishedCheckpoint),
    /// The installed journal's erasure decision certifies a clean root at its
    /// head. The checkpoint has no upload record in the successor suffix.
    AtErasure(PublishedCheckpoint),
}

/// The latest block catalog in `store`, probing forward from a stored `known` block with one fresh head per block.
/// Lists the block catalogs instead when there is no `known` block or it is no longer stored.
pub async fn latest_stored_block(store: &dyn ObjectStore, known: Option<BlockIndex>) -> Result<Option<BlockIndex>> {
    let mut latest = match known {
        Some(known) if known.0 >= 0 && block_stored(store, known).await? => known,
        _ => {
            let directory = ObjectKey::new("blocks")?;
            return Ok(store.list(Some(&directory)).await?.into_iter().filter_map(|entry| canonical_block_index(&entry.key)).max());
        }
    };
    while let Some(next) = latest.0.checked_add(1).map(BlockIndex) {
        if !block_stored(store, next).await? { break; }
        latest = next;
    }
    Ok(Some(latest))
}

pub(crate) fn canonical_block_index(key: &ObjectKey) -> Option<BlockIndex> {
    let index = block_index_from_key(key.as_str()).ok()?;
    (key.as_str() == block_key(index).ok()?.as_str()).then_some(index)
}

async fn block_stored(store: &dyn ObjectStore, index: BlockIndex) -> Result<bool> {
    match store.head_fresh(&ObjectKey::new(block_key(index)?)?).await {
        Ok(_) => Ok(true),
        Err(rtdb_storage::Error::MissingObject(_)) => Ok(false),
        Err(error) => Err(rtdb_types::Anomaly::from(error)),
    }
}

struct RestoreImage {
    root: Option<BlockCatalog>,
    table_blocks: BTreeMap<rtdb_types::TableRef, TableBlock>,
    tries: TrieCatalog,
    tables: TableCatalog,
}

pub struct BlockStore {
    store: Arc<dyn ObjectStore>,
    cache: Arc<BufferPool>,
    memory: Arc<MemoryBudget>,
    file_size_target: i64,
    #[cfg(feature = "checkpoint-bench")]
    segment_workers: Option<Arc<SegmentWorkerPool>>,
}
impl BlockStore {
    /// The object store and cache must share this database partition's storage prefix.
    pub fn new(store: Arc<dyn ObjectStore>, cache: Arc<BufferPool>, memory: Arc<MemoryBudget>, file_size_target: i64) -> Result<Arc<Self>> {
        TrieCatalog::new(file_size_target)?;
        Ok(Arc::new(Self {
            store, cache, memory, file_size_target,
            #[cfg(feature = "checkpoint-bench")]
            segment_workers: configured_pool_size().map(|limit| Arc::new(SegmentWorkerPool::new(limit))),
        }))
    }
    pub async fn recover(&self, config: TrieConfig, source_floor: SourcePosition, now: Timestamp, discovery: BlockDiscovery) -> Result<RecoveredPartition> {
        let published = match discovery {
            BlockDiscovery::AtErasure(checkpoint) if checkpoint.root_sha256.is_none() || checkpoint.boundary.0 < 0 => {
                return Err(invalid("The erasure checkpoint needs an exact root and replay cut"));
            }
            BlockDiscovery::FromPublished(checkpoint) | BlockDiscovery::AtPublished(checkpoint)
            | BlockDiscovery::AtErasure(checkpoint) => Some(checkpoint),
            _ => None,
        };
        let selected = self.load_selected_checkpoint(discovery, None, published).await?;
        let image = match selected {
            Some((root, table_blocks)) => self.prepare_legacy_restore(root, table_blocks, now, false)?,
            None => self.empty_restore_image()?,
        };
        self.restore(config, source_floor, discovery, published, image)
    }

    /// An exact SQL replay beginning before its first checkpoint.
    pub fn empty_replay_base(&self, config: TrieConfig, source_floor: SourcePosition) -> Result<RecoveredPartition> {
        self.restore(config, source_floor, BlockDiscovery::At(BlockIndex(-1)), None, self.empty_restore_image()?)
    }

    pub fn empty_snapshot_base(&self, config: TrieConfig, source_floor: SourcePosition, _now: Timestamp) -> Result<RecoveredPartition> {
        self.empty_replay_base(config, source_floor)
    }

    /// Restore an exact published business checkpoint without opening its receipt tables.
    pub async fn recover_held(&self, config: TrieConfig, source_floor: SourcePosition, now: Timestamp, checkpoint: PublishedCheckpoint) -> Result<RecoveredPartition> {
        IoRegion::reading_recovery(self.store.as_ref(), async {
            self.require_recovery_floor(checkpoint.block, None).await?;
            let block = self.load_fresh_catalog(checkpoint.block).await?;
            self.require_recovery_floor(checkpoint.block, Some(&block)).await?;
            if checkpoint.root_sha256.is_none() || block.publication_sha256() != checkpoint.root_sha256 || !checkpoint.accepts(&block) {
                return Err(invalid("The held checkpoint does not match its exact published root"));
            }
            let tables = self.load_tables_at_view(&block, true).await?;
            self.verify_primary_inventory_at_view(&block, &tables, true).await?;
            let image = self.prepare_legacy_restore(block, tables, now, true)?;
            self.restore(config, source_floor, BlockDiscovery::AtPublished(checkpoint), Some(checkpoint), image)
        }).await
    }

    /// Admits an ordinary latest checkpoint with the same cursor the driver will consume.
    /// An exact or restored checkpoint specifies its own recovery anchor.
    pub async fn recover_for_replay(&self, mut recovered: RecoveredPartition, logs: &Arc<PartitionLogs>,
        config: TrieConfig, now: Timestamp, cancellation: &CancellationToken) -> Result<RecoveredPartition> {
        if recovered.published_checkpoint.is_some_and(|checkpoint| checkpoint.boundary.epoch() != logs.replica_epoch) {
            return Err(invalid("The admitted checkpoint belongs to a different replica journal than the opened log"));
        }
        let source_floor = logs.source_floor()?;
        if !recovered.refresh_allowed { return Ok(recovered.with_source_floor(source_floor)); }
        let work = async {
            loop {
                let after = recovered.replica_start(logs)?;
                let gap = match logs.recovery_tail(after).await {
                    Ok(tail) => {
                        recovered.replay_tail = tail.map(|tail| PreparedReplay { logs: Arc::clone(logs), after, tail });
                        return Ok(recovered.with_source_floor(source_floor));
                    }
                    Err(error) if logs.is_recovery_prefix_gap(after, &error)
                        && recovered.published_checkpoint.is_none_or(|checkpoint| checkpoint.root_sha256.is_none()) => error,
                    Err(error) => return Err(error.into()),
                };
                let previous = recovered.block.as_ref().map(BlockCatalog::block_index);
                let published = recovered.published_checkpoint;
                drop(recovered);
                let Some(replacement) = self.load_selected_checkpoint(BlockDiscovery::List, previous, published).await? else {
                    return Err(gap.into());
                };
                let (root, table_blocks) = replacement;
                let image = self.prepare_legacy_restore(root, table_blocks, now, false)?;
                recovered = self.restore(config, source_floor, BlockDiscovery::List, published, image)?;
            }
        };
        cancellation.run_until_cancelled(work).await.ok_or_else(crate::progress::cancelled)?
    }

    fn empty_restore_image(&self) -> Result<RestoreImage> {
        let table_blocks = BTreeMap::new();
        let tables = TableCatalog::load(None, &table_blocks)?.with_system_tables()?;
        let tries = TrieCatalog::new(self.file_size_target)?;
        Ok(RestoreImage { root: None, table_blocks, tries, tables })
    }

    fn prepare_legacy_restore(
        &self,
        root: BlockCatalog,
        table_blocks: BTreeMap<rtdb_types::TableRef, TableBlock>,
        as_of: Timestamp,
        held: bool,
    ) -> Result<RestoreImage> {
        let tables = if held {
            TableCatalog::load_held(root.clone(), &table_blocks)?
        } else {
            TableCatalog::load(Some(root.clone()), &table_blocks)?
        }
        .with_system_tables()?;
        let tries = TrieCatalog::load(&table_blocks, self.file_size_target, as_of)?;
        Ok(RestoreImage { root: Some(root), table_blocks, tries, tables })
    }

    fn restore(
        &self,
        config: TrieConfig,
        source_floor: SourcePosition,
        discovery: BlockDiscovery,
        published: Option<PublishedCheckpoint>,
        image: RestoreImage,
    ) -> Result<RecoveredPartition> {
        let compaction_replay_cutoff = match discovery {
            BlockDiscovery::FromRestored { compaction_cutoff, .. } => Some(compaction_cutoff),
            _ => None,
        };
        let RestoreImage { root: block, table_blocks, tries, tables } = image;
        let partition = Arc::new(PartitionState::new(PartitionValue::loaded(tries, tables, config)?));
        let progress = AppliedProgress {
            source_position: block.as_ref().and_then(BlockCatalog::latest_source_position).unwrap_or(source_floor),
            tx_key: block.as_ref().and_then(BlockCatalog::latest_completed_tx), latest_result: None,
            external_token: block.as_ref().and_then(BlockCatalog::external_source_token).map(Arc::from),
        };
        let fence = match &block { Some(block) => TermFence::from_catalog(block)?, None => TermFence::from_boundary(rtdb_types::Term(0), None)? };
        let refresh_allowed = matches!(discovery, BlockDiscovery::List | BlockDiscovery::From(_) | BlockDiscovery::FromPublished(_));
        let published_checkpoint = block.as_ref().and_then(|block| {
            let root_sha256 = match discovery {
                BlockDiscovery::FromRestored { root_sha256: Some(digest), .. } => Some(digest),
                _ => published?.root_sha256,
            };
            block.boundary_replica_position().map(|boundary| PublishedCheckpoint {
                block: block.block_index(), boundary, root_sha256,
            })
        });
        let erasure_checkpoint = matches!(discovery, BlockDiscovery::AtErasure(_));
        Ok(RecoveredPartition { partition, block, progress, fence, table_blocks, compaction_replay_cutoff, refresh_allowed, published_checkpoint, erasure_checkpoint, replay_tail: None }.with_source_floor(source_floor))
    }
    async fn load_selected_checkpoint(&self, discovery: BlockDiscovery, previous: Option<BlockIndex>,
        published: Option<PublishedCheckpoint>) -> Result<Option<(BlockCatalog, BTreeMap<rtdb_types::TableRef, TableBlock>)>> {
        IoRegion::reading_recovery(self.store.as_ref(), async {
            let latest = self.latest_block(discovery).await?;
            let selected = match previous {
                Some(previous) => crate::checkpoint_discovery::newer_checkpoint(previous.0, latest.map(|index| index.0)).map(BlockIndex),
                None => latest,
            };
            let Some(mut index) = selected else {
                self.require_recovery_floor(BlockIndex(-1), None).await?;
                return Ok(None);
            };
            let root_sha256 = match discovery {
                BlockDiscovery::FromRestored { root_sha256, .. } => root_sha256,
                _ => published.and_then(|checkpoint| checkpoint.root_sha256),
            };
            let refresh = root_sha256.is_none() && matches!(discovery, BlockDiscovery::List | BlockDiscovery::From(_) | BlockDiscovery::FromPublished(_));
            loop {
                self.require_recovery_floor(index, None).await?;
                match self.load_checkpoint(index, published, root_sha256).await {
                    Ok((catalog, tables)) => {
                        self.require_recovery_floor(index, Some(&catalog)).await?;
                        return Ok(Some((catalog, tables)));
                    }
                    Err(error) if refresh && error.is(rtdb_types::AnomalyKind::MissingObject) => {
                        let listed = self.latest_block(BlockDiscovery::List).await?.map(|index| index.0);
                        let Some(next) = crate::checkpoint_discovery::newer_checkpoint(index.0, listed) else {
                            return Err(error);
                        };
                        index = BlockIndex(next);
                    }
                    Err(error) => return Err(error),
                }
            }
        }).await
    }

    async fn require_recovery_floor(&self, block: BlockIndex, catalog: Option<&BlockCatalog>) -> Result<()> {
        let Some(local) = self.store.local_maintenance_store() else { return Ok(()); };
        let Some(fence) = local.erasure_recovery_fence().await? else { return Ok(()); };
        if let Some(catalog) = catalog {
            fence.require(block, catalog.latest_source_position(), catalog.boundary_replica_position(), catalog.publication_sha256())?;
        } else if block < fence.block {
            return Err(rtdb_crypt::erased_under_view());
        }
        Ok(())
    }

    async fn latest_block(&self, discovery: BlockDiscovery) -> Result<Option<BlockIndex>> {
        let exists = move |index: BlockIndex| block_stored(self.store.as_ref(), index);
        let discovery = match discovery {
            BlockDiscovery::AtPublished(published) | BlockDiscovery::AtErasure(published) => BlockDiscovery::At(published.block),
            BlockDiscovery::FromPublished(published) if published.root_sha256.is_some() => BlockDiscovery::At(published.block),
            BlockDiscovery::FromRestored { checkpoint, root_sha256: Some(_), .. } => BlockDiscovery::At(checkpoint),
            other => other,
        };
        if let BlockDiscovery::At(block) = discovery { self.require_recovery_floor(block, None).await?; }
        let mut latest = match discovery {
            BlockDiscovery::At(block) if exists(block).await? => return Ok(Some(block)),
            BlockDiscovery::At(block) => return Err(rtdb_types::Anomaly::new(rtdb_types::AnomalyCategory::Unavailable, "rtdb.replication/block-gone", format!("Block {} is no longer stored", block.0))),
            BlockDiscovery::From(hint) => return latest_stored_block(self.store.as_ref(), Some(hint)).await,
            BlockDiscovery::FromPublished(checkpoint) => {
                if !exists(checkpoint.block).await? {
                    return self.latest_listed_block().await?.filter(|index| *index >= checkpoint.block)
                        .map(Some).ok_or_else(|| rtdb_types::Anomaly::new(
                            rtdb_types::AnomalyCategory::Unavailable, "rtdb.replication/block-gone",
                            format!("Published checkpoint {} and its successors could not be found", checkpoint.block.0),
                        ));
                }
                checkpoint.block
            }
            BlockDiscovery::FromRestored { checkpoint, .. } if exists(checkpoint).await? => checkpoint,
            BlockDiscovery::FromRestored { checkpoint, .. } => return Err(rtdb_types::Anomaly::new(
                rtdb_types::AnomalyCategory::Unavailable, "rtdb.replication/block-gone",
                format!("Restored checkpoint {} is no longer stored", checkpoint.0),
            )),
            _ => return self.latest_listed_block().await,
        };
        while let Some(next) = latest.0.checked_add(1).map(BlockIndex) {
            if !exists(next).await? { break; }
            latest = next;
        }
        Ok(Some(latest))
    }

    pub(crate) async fn latest_listed_block(&self) -> Result<Option<BlockIndex>> { latest_stored_block(self.store.as_ref(), None).await }

    pub(crate) async fn collect_serving_checkpoints(&self, epoch: u64, checkpoint: PublishedCheckpoint,
        seal: &ServingCheckpointSeal, cancellation: &CancellationToken) -> Result<()> {
        let Some(local) = self.store.local_maintenance_store().filter(|store| store.defers_trie_releases()) else { return Ok(()); };
        let Some(custody) = local.try_lock_recovery_deletion().await? else { return Ok(()); };
        IoRegion::retaining(custody, async {
            check_cancelled(cancellation)?;
            let selected = self.load_fresh_catalog(checkpoint.block).await?;
            if checkpoint.root_sha256.is_none() || selected.publication_sha256() != checkpoint.root_sha256
                || selected.boundary_replica_position() != Some(checkpoint.boundary)
            {
                return Err(invalid("Serving checkpoint collection requires the adopted upload"));
            }
            let Some(key) = &selected.as_proto().serving_checkpoint_object else { return Ok(()); };
            let image = serving_checkpoint_id(key)?;
            seal.verify(self.store.as_ref(), &self.memory, image).await?;
            let database = seal.database();
            let files = self.store.list(Some(&ObjectKey::new(format!("db/{database}/file"))?)).await?;
            let mut roots = vec![image];
            for stored in self.store.list(Some(&ObjectKey::new("blocks")?)).await? {
                check_cancelled(cancellation)?;
                let Some(index) = canonical_block_index(&stored.key) else { continue; };
                if index == checkpoint.block { continue; }
                let catalog = self.load_fresh_catalog(index).await?;
                if let Some(key) = &catalog.as_proto().serving_checkpoint_object {
                    roots.push(serving_checkpoint_id(key)?);
                }
            }
            let reachable = Reachability::from_roots(database, epoch, roots)?;
            let plan = reachable.plan_gc(files.iter().map(|object| &object.key));
            check_cancelled(cancellation)?;
            plan.execute(self.store.as_ref()).await.map(drop)
        }).await
    }

    async fn load_catalog(&self, index: BlockIndex) -> Result<BlockCatalog> {
        let lease = self.cache.get(&ObjectKey::new(block_key(index)?)?).await?;
        self.decode_catalog(index, lease.as_slice())
    }

    pub(crate) async fn load_fresh_catalog(&self, index: BlockIndex) -> Result<BlockCatalog> {
        let key = ObjectKey::new(block_key(index)?)?;
        let (bytes, _read) = self.read_checkpoint_metadata(&key).await?;
        self.decode_catalog(index, &bytes)
    }

    async fn read_checkpoint_metadata(&self, key: &ObjectKey) -> Result<(Bytes, Arc<MemoryReservation>)> {
        let size = usize::try_from(self.store.head_fresh(key).await?.size)
            .map_err(|_| invalid("Checkpoint metadata exceeds addressable memory"))?;
        let read = self.memory.reserve(size)?;
        let bytes = IoRegion::retaining(read.clone(), self.store.get_fresh_exact(key, size)).await?;
        Ok((bytes, read))
    }

    fn decode_catalog(&self, index: BlockIndex, bytes: &[u8]) -> Result<BlockCatalog> {
        let block = BlockCatalog::decode_reserved(bytes, self.reserve_decode(bytes.len())?)?;
        if block.block_index() != index { return Err(invalid("Block filename and payload index differ")); }
        Ok(block)
    }

    pub(crate) async fn retained_catalogs(&self, selected: &BlockCatalog, replica_epoch: StorageEpoch, cancellation: &CancellationToken) -> Result<Vec<HistoricalCatalog>> {
        IoRegion::reading_recovery(self.store.as_ref(), async {
            let Some(mut next_boundary) = selected.boundary_replica_position() else { return Ok(Vec::new()); };
            let mut retained = Vec::new();
            for index in (0..selected.block_index().0).rev().map(BlockIndex) {
                check_cancelled(cancellation)?;
                let key = ObjectKey::new(block_key(index)?)?;
                match self.store.head_fresh(&key).await {
                    Ok(_) => (),
                    Err(rtdb_storage::Error::MissingObject(_)) => break,
                    Err(error) => return Err(error.into()),
                }
                let catalog = self.load_catalog(index).await?;
                let Some(boundary) = catalog.boundary_replica_position().filter(|boundary| {
                    boundary.after_offset(replica_epoch) >= 0 && *boundary < next_boundary
                }) else { break; };
                let reservation = self.memory.reserve(1024)?;
                retained.push(HistoricalCatalog { catalog, boundary, confirmed: false, _reservation: reservation });
                next_boundary = boundary;
            }
            retained.reverse();
            Ok(retained)
        }).await
    }

    pub(crate) async fn historical_confirmation(&self, expected: &BlockCatalog, storage_version: StorageVersion, storage_epoch: StorageEpoch, cancellation: &CancellationToken) -> Result<RecoveredBlockConfirmation> {
        let (catalog, tables) = self.load(expected.block_index()).await?;
        if catalog.as_proto() != expected.as_proto() { return Err(invalid("Historical block differs from its observed boundary checkpoint")); }
        let confirmation = RecoveredBlockConfirmation::new(catalog, &tables, storage_version, storage_epoch, &self.memory)?;
        self.require_confirmation_files(&confirmation, cancellation).await?;
        Ok(confirmation)
    }

    pub(crate) async fn require_confirmation_files(&self, confirmation: &RecoveredBlockConfirmation, cancellation: &CancellationToken) -> Result<()> {
        IoRegion::reading_recovery(self.store.as_ref(), async {
            let index = confirmation.catalog.block_index();
            let key = TrieKey::l0(index)?;
            let ReplicaBody::BlockUploaded(upload) = &confirmation.body else { return Err(invalid("Recovered confirmation has no upload body")); };
            let written = upload.tries.iter().map(|detail| legacy_table_ref(detail.table_name.as_deref().unwrap_or_default())).collect::<Result<BTreeSet<_>>>()?;
            check_cancelled(cancellation)?;
            let stored = self.load_fresh_catalog(index).await?;
            validate_uploaded_root(&stored, upload, true)?;
            for entry in confirmation.catalog.table_entries()? {
                check_cancelled(cancellation)?;
                self.store.head_fresh(&ObjectKey::new(entry.slug.block_key(index)?)?).await?;
                if written.contains(&entry.table) {
                    self.store.head_fresh(&ObjectKey::new(entry.slug.data_key(&key))?).await?;
                    self.store.head_fresh(&ObjectKey::new(entry.slug.metadata_key(&key))?).await?;
                }
            }
            Ok(())
        }).await
    }

    pub(crate) fn memory(&self) -> &Arc<MemoryBudget> { &self.memory }

    pub(crate) fn object_store(&self) -> &dyn ObjectStore { self.store.as_ref() }
    pub(crate) fn storage(&self) -> &Arc<BufferPool> { &self.cache }

    pub async fn load(&self, index: BlockIndex) -> Result<(BlockCatalog, BTreeMap<rtdb_types::TableRef, TableBlock>)> {
        IoRegion::reading_recovery(self.store.as_ref(), async {
            let block = self.load_fresh_catalog(index).await?;
            let tables = self.load_tables(&block).await?;
            Ok((block, tables))
        }).await
    }

    pub(crate) async fn read_back_produced(self: &Arc<Self>, index: BlockIndex)
        -> Result<(BlockCatalog, BTreeMap<rtdb_types::TableRef, TableBlock>)> {
        let Some(local) = self.store.checkpoint_publication_store().filter(|_| cfg!(target_os = "macos")) else {
            return self.load(index).await;
        };
        let blocks = Arc::clone(self);
        IoRegion::reading_recovery(self.store.as_ref(), local.read_checkpoint(move |reader| {
            let block = {
                let bytes = reader.read(&ObjectKey::new(block_key(index)?)?, &blocks.memory)?;
                blocks.decode_catalog(index, bytes.as_slice())?
            };
            let mut tables = BTreeMap::new();
            for entry in block.table_entries()? {
                let key = ObjectKey::new(entry.slug.block_key(index)?)?;
                let bytes = reader.read(&key, &blocks.memory)?;
                let table = blocks.decode_table_block(&block, &entry, bytes.as_slice())?;
                tables.insert(entry.table, table);
            }
            Ok((block, tables))
        })).await
    }

    async fn load_checkpoint(&self, index: BlockIndex, published: Option<PublishedCheckpoint>, root_sha256: Option<[u8; 32]>) -> Result<(BlockCatalog, BTreeMap<rtdb_types::TableRef, TableBlock>)> {
        let block = self.load_fresh_catalog(index).await?;
        if root_sha256.is_some_and(|expected| !block.matches_checkpoint_root(expected, true)) {
            return Err(invalid("The stored checkpoint root or manifest does not match the directory receipt"));
        }
        if published.is_some_and(|expected| !expected.accepts(&block)) {
            return Err(invalid("The stored checkpoint does not match or advance the admitted checkpoint in its replica journal"));
        }
        let tables = self.load_tables(&block).await?;
        self.verify_primary_inventory(&block, &tables).await?;
        Ok((block, tables))
    }

    /// Verifies the extent of each primary required by the authenticated checkpoint.
    pub async fn verify_primary_inventory(&self, root: &BlockCatalog,
        tables: &BTreeMap<rtdb_types::TableRef, TableBlock>,
    ) -> Result<()> {
        self.verify_primary_inventory_at_view(root, tables, false).await
    }

    async fn verify_primary_inventory_at_view(&self, root: &BlockCatalog,
        tables: &BTreeMap<rtdb_types::TableRef, TableBlock>, held: bool,
    ) -> Result<()> {
        let invalid_extent = |key| Anomaly::fault("rtdb.replication/checkpoint-primary-extent",
            format!("The checkpoint primary file has the wrong length: {key}")).with_kind(rtdb_types::AnomalyKind::CorruptObject);
        for entry in root.table_entries()? {
            if held && entry.table.stores_expiring_transaction_metadata() { continue; }
            let table = tables.get(&entry.table).ok_or_else(|| invalid("The checkpoint has no table block"))?;
            for trie in table.trie_details() {
                for path in trie.checkpoint_files(&entry.slug, CheckpointContents::Primary)? {
                    let key = ObjectKey::new(path)?;
                    let size = self.store.head_fresh(&key).await?.size;
                    if size == 0 || key.as_str().contains("/data/")
                        && trie.data_file_size.is_some_and(|expected| u64::try_from(expected) != Ok(size))
                    {
                        return Err(invalid_extent(key));
                    }
                }
            }
        }
        Ok(())
    }

    async fn load_tables(&self, block: &BlockCatalog) -> Result<BTreeMap<rtdb_types::TableRef, TableBlock>> {
        self.load_tables_at_view(block, false).await
    }

    async fn load_tables_at_view(&self, block: &BlockCatalog, held: bool) -> Result<BTreeMap<rtdb_types::TableRef, TableBlock>> {
        let index = block.block_index();
        let mut tables = BTreeMap::new();
        for entry in block.table_entries()? {
            if held && entry.table.stores_expiring_transaction_metadata() { continue; }
            let (bytes, _read) = self.read_checkpoint_metadata(&ObjectKey::new(entry.slug.block_key(index)?)?).await?;
            let table = self.decode_table_block(block, &entry, &bytes)?;
            tables.insert(entry.table, table);
        }
        Ok(tables)
    }

    fn decode_table_block(&self, block: &BlockCatalog, entry: &rtdb_format::catalog::TableEntry, bytes: &[u8]) -> Result<TableBlock> {
        if !block.matches_table_block(entry.oid, &rtdb_format::catalog::publication_digest(bytes)) {
            return Err(invalid(format!("The stored table block for {} does not match its checkpoint manifest", entry.table.schema_and_table())));
        }
        TableBlock::decode_reserved(bytes, self.reserve_decode(bytes.len())?)
    }
    pub async fn produce(&self, prepared: &BlockPreparation, boundary: &ReplicaRecord, databases: BTreeMap<String, DatabaseConfig>) -> Result<ProducedBlock> {
        self.produce_cancellable(prepared, boundary, databases, &CancellationToken::new()).await
    }
    /// Cancellation is observed between pages and completed storage operations; an upload already started is awaited.
    pub async fn produce_cancellable(&self, prepared: &BlockPreparation, boundary: &ReplicaRecord, databases: BTreeMap<String, DatabaseConfig>, cancellation: &CancellationToken) -> Result<ProducedBlock> {
        self.produce_with_search(prepared, boundary, databases, cancellation, None, None, Mark::start(false)).await
    }

    pub(crate) async fn produce_with_search(&self, prepared: &BlockPreparation, boundary: &ReplicaRecord,
        databases: BTreeMap<String, DatabaseConfig>, cancellation: &CancellationToken,
        search: Option<&dyn crate::ServingSearchBuilder>, serving_checkpoint: Option<ServingCheckpoint>,
        _production_started: Mark,
    ) -> Result<ProducedBlock> {
        #[cfg(feature = "checkpoint-bench")]
        let produce_entered_ns = _production_started.elapsed_ns();
        check_cancelled(cancellation)?;
        let ReplicaBody::BlockBoundary(message) = &boundary.envelope.message else { return Err(invalid("Block production requires a boundary")); };
        let index = BlockIndex(message.block_index.unwrap_or_default());
        if index != prepared.block_index() { return Err(invalid("Boundary does not match the current live block")); }
        let key = ObjectKey::new(block_key(index)?)?;
        #[cfg(feature = "checkpoint-bench")]
        let root_lookup_started_ns = _production_started.elapsed_ns();
        let exists = match self.store.head_fresh(&key).await {
            Ok(_) => true,
            Err(rtdb_storage::Error::MissingObject(_)) => false,
            Err(error) => return Err(error.into()),
        };
        #[cfg(feature = "checkpoint-bench")]
        let root_lookup_finished_ns = _production_started.elapsed_ns();
        if exists {
            let (catalog, tables) = self.load(index).await?;
            validate_boundary(&catalog, prepared, boundary)?;
            if let Some(checkpoint) = serving_checkpoint {
                checkpoint.verify(self.store.as_ref(), catalog.as_proto().serving_checkpoint.as_deref(),
                    catalog.as_proto().serving_checkpoint_object.as_deref()).await?;
            }
            return Ok(ProducedBlock { catalog, tries: l0_tries(index, &tables)? });
        }
        let mut publication = match self.store.checkpoint_publication_store().filter(|_| search.is_none()) {
            Some(local) => local.begin_checkpoint_publication().await?,
            None => None,
        };
        let defer_publication = serving_checkpoint.is_none()
            && publication.as_ref().is_some_and(rtdb_storage::LocalPublicationBatch::can_defer_phases);
        let mut probe = BlockProbe::new(defer_publication
            && publication.as_ref().is_some_and(rtdb_storage::LocalPublicationBatch::uses_segments));
        let primary_started = Mark::start(probe.enabled());
        let captured_catalog = prepared.value().table_catalog().as_ref();
        let table_catalog = if defer_publication && prepared.value().live().tables().keys()
            .all(|table| captured_catalog.entry(table).is_some()) {
            Cow::Borrowed(captured_catalog)
        } else {
            Cow::Owned(prepared.table_catalog()?)
        };
        probe.prepared_catalog(primary_started.elapsed_ns());
        let mut staged_primaries = match publication.as_mut().filter(|_| defer_publication && cfg!(target_os = "macos")) {
            Some(batch) => self.stage_local_primaries(
                prepared, &table_catalog, batch, cancellation, matches!(&table_catalog, Cow::Borrowed(_)),
                &mut probe, primary_started,
            ).await?,
            None => BTreeMap::new(),
        };
        let artefact_lookup_started = Mark::start(probe.enabled());
        self.read_staged_primary_artefacts(&table_catalog, index, &mut staged_primaries, cancellation).await?;
        probe.looked_up_artefacts(artefact_lookup_started);
        let segment_memory = publication.as_ref().filter(|batch| batch.uses_segments())
            .map(|_| parallel_staging_budget(&self.memory));
        let mut tries = BTreeMap::new();
        for (table, live) in prepared.value().live().tables() {
            check_cancelled(cancellation)?;
            if live.row_count() == 0 { continue; }
            let entry = table_catalog.entry(table).ok_or_else(|| invalid("Live table has no recorded storage slug"))?;
            if let Some(staged) = staged_primaries.remove(table) {
                tries.insert(table.clone(), vec![staged]);
                continue;
            }
            let trie = TrieKey::l0(index)?;
            let mut metadata = MetadataBuilder::new(false, false);
            let mut reservations = Vec::new();
            let private = self.store.local_erasure_custody().is_some();
            if private && search.is_some() { return Err(crate::default_erasure::unsupported()); }
            let data_key = ObjectKey::new(entry.slug.data_key(&trie))?;
            let release_receipt_l0 = self.store.releases_receipt_l0() && table.stores_expiring_transaction_metadata()
                && rtdb_format::keys::is_receipt_l0_file(data_key.as_str());
            let mut batch = publication.as_mut().filter(|_| !release_receipt_l0);
            if let Some(batch) = batch.as_mut() && let Some(memory) = &segment_memory {
                let mut primary_probe = PrimaryProbe::new(probe.enabled());
                let worker_started = primary_started.elapsed_ns();
                match stage_segment_primary(live, prepared.prepared_table(table), memory, cancellation, &mut primary_probe).await {
                    Ok((mut notice, data, metadata)) => {
                        let worker_finished = primary_started.elapsed_ns();
                        let metadata_key = ObjectKey::new(entry.slug.metadata_key(&trie))?;
                        batch.stage_segment_bytes([(data_key, data), (metadata_key, metadata)])?;
                        notice.artefacts = self.staged_table_artefacts(entry, index).await?.unwrap_or_default();
                        tries.insert(table.clone(), vec![notice]);
                        probe.record(primary_probe, worker_started, worker_finished);
                        continue;
                    }
                    Err(error) if error.code == "rtdb/memory-budget-exceeded" => (),
                    Err(error) => return Err(error),
                }
            }
            let named = if private || batch.is_some() { None } else { Some(tempfile::NamedTempFile::new().map_err(io_error)?) };
            let staged = match batch.as_deref_mut() {
                Some(batch) => Some(batch.prepare_file(data_key.clone()).await?),
                None => None,
            };
            let temporary = match (&staged, &named) {
                (Some(staged), _) => staged.file().try_clone(),
                (None, Some(file)) => file.reopen(),
                (None, None) => tempfile::tempfile(),
            }.map_err(io_error)?;
            let mut writer = None;
            let pages = live.block_pages(&self.memory)?;
            let mut write = |page: CheckpointPage<'_>| write_file_page(&mut writer, &temporary, &self.memory, page, false);
            write_node(live.trie().root(), &pages, None, &self.memory, &mut write, &mut metadata, &mut reservations, cancellation, &mut PrimaryProbe::default()).await?;
            let mut file = writer.ok_or_else(|| invalid("Nonempty live table produced no pages"))?.finish()?;
            let directory = PageDirectory::capture(&mut file, &self.memory)?;
            let size = i64::try_from(file.metadata().map_err(io_error)?.len()).map_err(io_error)?;
            let data = if let Some(staged) = staged {
                drop(file);
                drop(temporary);
                staged.stage();
                None
            } else {
                rtdb_storage::sync_file(&file, self.store.apple_sync()).map_err(io_error)?;
                match &named {
                    None => self.store.put_private_file(&data_key, file, release_receipt_l0).await?,
                    Some(temporary) => self.store.put_file_with_publication(&data_key, temporary.path()).await?,
                }
            };
            check_cancelled(cancellation)?;
            let _metadata_serialization = self.memory.reserve(metadata_serialization_bound(&metadata, &directory)?)?;
            let (metadata_file, summary) = metadata.finish()?;
            let (bytes, run_index) = metadata_file.write_run_index(&directory, Vec::new())?;
            let metadata_file_size = bytes.len() as u64;
            let metadata_key = ObjectKey::new(entry.slug.metadata_key(&trie))?;
            let metadata = if let Some(batch) = batch {
                stage_checkpoint_bytes(batch, metadata_key.clone(), bytes, segment_memory.as_ref()).await?;
                None
            } else {
                self.store.put_with_publication(&metadata_key, Bytes::from(bytes)).await?
            };
            let artefacts = match (self.staged_table_artefacts(entry, index).await?, search) {
                (Some(records), _) => records,
                (None, Some(search)) => search.seal(prepared.value(), table, &trie, named.as_ref().ok_or_else(crate::default_erasure::unsupported)?.path(), size as u64, cancellation).await?,
                (None, None) => Vec::new(),
            };
            let mut notification = CatalogTrie::notification(trie, size, Some(summary))?;
            notification.metadata_file_size = Some(metadata_file_size);
            notification.run_index = Some(run_index);
            notification.artefacts = artefacts;
            let data = if release_receipt_l0 && data.is_none() { self.store.retirement_publication(&data_key).await? } else { data };
            let metadata = if release_receipt_l0 && metadata.is_none() { self.store.retirement_publication(&metadata_key).await? } else { metadata };
            if data.is_some() || metadata.is_some() {
                notification.published_files = Some(proto::TrieFileVersions {
                    data: data.map(Into::into), metadata: metadata.map(Into::into),
                });
            }
            tries.insert(table.clone(), vec![notification]);
            tokio::task::yield_now().await;
        }
        let catalog_started = Mark::start(probe.enabled());
        let primary_wall_ns = primary_started.offset_of(catalog_started);
        let mut catalog_probe = CatalogProbe::new(probe.enabled());
        let timestamp = boundary.metadata.timestamp;
        let staged_tables = if let Some(batch) = publication.as_mut().filter(|batch| defer_publication && !batch.uses_segments()) {
            check_cancelled(cancellation)?;
            let mut tables = Vec::new();
            let mut keys = Vec::new();
            for entry in table_catalog.entries() {
                keys.push(ObjectKey::new(entry.slug.block_key(index)?)?);
                tables.push((entry.oid, entry.table.clone()));
            }
            let prepared = prepared.clone();
            let tries = tries.clone();
            let cancellation = cancellation.clone();
            batch.stage_next_files(keys, move |files| {
                let table_blocks = prepared.table_blocks(&tries, timestamp)?;
                let mut digests = BTreeMap::new();
                for ((oid, table), mut file) in tables.into_iter().zip(files.iter().copied()) {
                    check_cancelled(&cancellation)?;
                    let block = table_blocks.get(&table).ok_or_else(|| invalid("Recorded table has no block metadata"))?;
                    let bytes = block.encode();
                    digests.insert(oid, Sha256::digest(&bytes).to_vec());
                    file.write_all(&bytes).map_err(io_error)?;
                }
                Ok(digests)
            }).await?
        } else {
            None
        };
        let sha256_by_oid = if let Some(digests) = staged_tables {
            digests
        } else {
            let prepare_tables = async { catalog_probe.assemble(prepared, &tries, timestamp) };
            let table_blocks = match publication.as_mut() {
                Some(batch) if defer_publication => {
                    check_cancelled(cancellation)?;
                    batch.finish_phase(prepare_tables).await??
                }
                Some(batch) => {
                    check_cancelled(cancellation)?;
                    batch.flush().await?;
                    prepare_tables.await?
                }
                None => prepare_tables.await?,
            };
            let mut digests = BTreeMap::new();
            for entry in table_catalog.entries() {
                check_cancelled(cancellation)?;
                let block = table_blocks.get(&entry.table).ok_or_else(|| invalid("Recorded table has no block metadata"))?;
                let (bytes, digest) = catalog_probe.encode_table(
                    || block.encode(), |bytes| Sha256::digest(bytes).to_vec(),
                );
                digests.insert(entry.oid, digest);
                let staging_started = Mark::start(probe.enabled());
                let key = ObjectKey::new(entry.slug.block_key(index)?)?;
                match publication.as_mut() {
                    Some(batch) => stage_checkpoint_bytes(batch, key, bytes, segment_memory.as_ref()).await?,
                    None => self.store.put(&key, Bytes::from(bytes)).await?,
                }
                catalog_probe.staged_table(staging_started);
            }
            digests
        };
        if !defer_publication && let Some(batch) = publication.take() {
            check_cancelled(cancellation)?;
            batch.finish().await?;
        }
        let prepare_root = async {
            let tx_key = prepared.value().live().latest_completed_tx();
            check_cancelled(cancellation)?;
            let (serving_checkpoint, serving_checkpoint_object) = match serving_checkpoint {
                Some(checkpoint) => checkpoint.store(self.store.as_ref()).await?,
                None => (None, None),
            };
            check_cancelled(cancellation)?;
            catalog_probe.encode_root(|| {
                let mut catalog = BlockCatalog::from_proto(block_pb::Block {
                    block_index: Some(index.0), latest_completed_tx: tx_key.map(|key| block_pb::TxKey { tx_id: Some(key.tx_id.0), system_time: Some(key.system_time.0) }),
                    latest_processed_msg_id: message.latest_processed_msg_id,
                    tables: table_catalog.entries().map(|entry| entry.to_proto()).collect(), secondary_databases: databases,
                    boundary_replica_msg_id: Some(boundary.metadata.position.0), external_source_token: message.external_source_token.clone(),
                    term_id: Some(boundary.envelope.term.0), boundary_term_seq: boundary.envelope.term_sequence.map(|sequence| sequence.0),
                    naming_epoch: Some(i64::try_from(prepared.value().trie_catalog().naming_epoch()).map_err(|_| invalid("Naming epoch exceeds the block format"))?),
                    table_block_manifest: Some(block_pb::TableBlockManifest { sha256_by_oid }),
                    serving_checkpoint, serving_checkpoint_object,
                    relation_oid_order: None,
                })?;
                let bytes = catalog.encode_for_publication();
                Ok::<_, Anomaly>((catalog, bytes))
            })
        };
        let (catalog, bytes) = match publication.as_mut() {
            Some(batch) => {
                check_cancelled(cancellation)?;
                batch.finish_phase(prepare_root).await??
            }
            None => prepare_root.await?,
        };
        let publish_started = Mark::start(probe.enabled());
        let catalog_wall_ns = catalog_started.offset_of(publish_started);
        if let Some(mut batch) = publication {
            stage_checkpoint_bytes(&mut batch, key, bytes, segment_memory.as_ref()).await?;
            batch.finish().await?;
        } else {
            self.store.put(&key, Bytes::from(bytes)).await?;
        }
        let publish_wall_ns = publish_started.elapsed_ns();
        probe.emit(index, tries.len(), primary_wall_ns, catalog_wall_ns, publish_wall_ns,
            #[cfg(feature = "checkpoint-bench")]
            _production_started.enabled().then(|| BuildTiming {
                produce_entered_ns, root_lookup_started_ns, root_lookup_finished_ns,
                l0_started_ns: _production_started.offset_of(primary_started),
                publication_completed_ns: _production_started.offset_of(publish_started) + publish_wall_ns,
            }),
        );
        catalog_probe.emit(index);
        Ok(ProducedBlock { catalog, tries })
    }

    async fn stage_local_primaries(
        &self, prepared: &BlockPreparation, catalog: &TableCatalog,
        publication: &mut rtdb_storage::LocalPublicationBatch<'_>, cancellation: &CancellationToken,
        prepare_metadata: bool, probe: &mut BlockProbe, primary_started: Mark,
    ) -> Result<BTreeMap<rtdb_types::TableRef, CatalogTrie>> {
        let trie = TrieKey::l0(prepared.block_index())?;
        let mut jobs = Vec::new();
        let mut keys = Vec::new();
        for (table, live) in prepared.value().live().tables() {
            check_cancelled(cancellation)?;
            if live.row_count() == 0 { continue; }
            let entry = catalog.entry(table).ok_or_else(|| invalid("Live table has no recorded storage slug"))?;
            let data = ObjectKey::new(entry.slug.data_key(&trie))?;
            if self.store.releases_receipt_l0() && table.stores_expiring_transaction_metadata()
                && rtdb_format::keys::is_receipt_l0_file(data.as_str()) {
                continue;
            }
            keys.push(data);
            keys.push(ObjectKey::new(entry.slug.metadata_key(&trie))?);
            jobs.push(Arc::clone(live));
        }
        let job_list_ready_ns = primary_started.elapsed_ns();
        if jobs.len() < 4 {
            return Ok(BTreeMap::new());
        }
        #[cfg(feature = "checkpoint-bench")]
        let pool = self.segment_workers.as_ref().filter(|_| publication.uses_segments());
        #[cfg(feature = "checkpoint-bench")]
        let (worker_limit, worker_pool) = (pool.map_or(MAX_WORKERS, |pool| pool.limit()), pool.is_some());
        #[cfg(not(feature = "checkpoint-bench"))]
        let (worker_limit, worker_pool) = (MAX_WORKERS, false);
        let tables_per_worker = jobs.len().div_ceil(worker_limit);
        let mut keys = keys.into_iter();
        let groups: Vec<Vec<ObjectKey>> = jobs.chunks(tables_per_worker).map(|tables| {
            keys.by_ref().take(tables.len() * 2).collect()
        }).collect();
        let memory = parallel_staging_budget(&self.memory);
        let cancellation = cancellation.clone();
        let notices = if publication.uses_segments() {
            let measure = probe.enabled();
            let staging = SegmentStaging { prepared: prepared.clone(), prepare_metadata, memory,
                cancellation, started: primary_started, measure };
            #[cfg(feature = "checkpoint-bench")]
            let pool = pool.cloned();
            let submitted_ns = primary_started.elapsed_ns();
            probe.prepared_parallel_jobs(job_list_ready_ns, submitted_ns, worker_pool);
            let staged = tokio::task::spawn_blocking(move || {
                let entered_ns = primary_started.elapsed_ns();
                #[cfg(feature = "checkpoint-bench")]
                if let Some(pool) = pool {
                    let (staged, launched_ns) = pool.stage(staging, &jobs, groups, tables_per_worker)?;
                    return Ok((staged, entered_ns, launched_ns, primary_started.elapsed_ns()));
                }
                let (staged, launched_ns) = staging.stage_scoped(&jobs, groups, tables_per_worker)?;
                Ok::<_, Anomaly>((staged, entered_ns, launched_ns, primary_started.elapsed_ns()))
            }).await.map_err(io_error)?;
            let resumed_ns = primary_started.elapsed_ns();
            match staged {
                Ok((staged, entered_ns, launched_ns, joined_ns)) => {
                    let workers = staged.len();
                    let handoff_started = Mark::start(measure);
                    let mut objects = Vec::new();
                    let mut notices = Vec::new();
                    for (group, launch) in staged {
                        probe.record(group.probe, group.started_ns, group.finished_ns);
                        probe.launched_worker(launch);
                        objects.extend(group.objects);
                        notices.push(group.tables);
                    }
                    probe.joined_workers(workers, submitted_ns, entered_ns, launched_ns, joined_ns, resumed_ns);
                    publication.stage_segment_bytes(objects)?;
                    probe.handed_off_buffers(handoff_started);
                    Some(notices)
                }
                Err(error) if error.code == "rtdb/memory-budget-exceeded" => None,
                Err(error) => return Err(error),
            }
        } else {
            let captured = prepare_metadata.then(|| prepared.clone());
            publication.stage_parallel_files(groups, move |index, files| {
                let tables = jobs.chunks(tables_per_worker).nth(index).expect("staging groups follow the table groups");
                let attempt = futures::executor::block_on(async {
                    let mut notices = Vec::with_capacity(tables.len());
                    for (live, pair) in tables.iter().zip(files.chunks_exact(2)) {
                        check_cancelled(&cancellation)?;
                        let metadata = captured.as_ref().map(|prepared| prepared.prepare_table_metadata(live.table()))
                            .transpose()?.flatten();
                        let (notice, data, bytes) = stage_live_primary_at(live, &memory, &cancellation, pair[0], true).await?;
                        drop(data);
                        let mut metadata_file = pair[1];
                        metadata_file.write_all(&bytes).map_err(io_error)?;
                        notices.push((live.table().clone(), notice, metadata));
                    }
                    Ok::<_, Anomaly>(notices)
                });
                match attempt {
                    Ok(notices) => Ok(Some(notices)),
                    Err(error) if error.code == "rtdb/memory-budget-exceeded" => Ok(None),
                    Err(error) => Err(error),
                }
            }).await?
        };
        let Some(notices) = notices else { return Ok(BTreeMap::new()); };
        let mut primaries = BTreeMap::new();
        let mut metadata = Vec::new();
        for (table, notice, table_metadata) in notices.into_iter().flatten() {
            primaries.insert(table, notice);
            metadata.extend(table_metadata);
        }
        if prepare_metadata {
            prepared.retain_table_metadata(metadata)?;
        }
        Ok(primaries)
    }

    async fn read_staged_primary_artefacts(
        &self, catalog: &TableCatalog, index: BlockIndex,
        staged: &mut BTreeMap<rtdb_types::TableRef, CatalogTrie>, cancellation: &CancellationToken,
    ) -> Result<()> {
        if staged.is_empty() { return Ok(()); }
        let local = self.store.checkpoint_publication_store().ok_or_else(|| invalid("Staged primaries require local storage"))?;
        let mut keys = Vec::with_capacity(staged.len());
        for table in staged.keys() {
            check_cancelled(cancellation)?;
            let entry = catalog.entry(table).ok_or_else(|| invalid("Live table has no recorded storage slug"))?;
            keys.push((table.clone(), ObjectKey::new(entry.slug.block_key(index)?)?));
        }
        let memory = Arc::clone(&self.memory);
        let cancellation = cancellation.clone();
        let artefacts = local.read_checkpoint(move |reader| {
            keys.into_iter().map(|(table, key)| {
                check_cancelled(&cancellation)?;
                match reader.read(&key, &memory) {
                    Ok(bytes) => {
                        let body = bytes.as_slice();
                        let reservation = reserve_checkpoint_decode(&memory, body.len())?;
                        decode_staged_table_artefacts(&table, index, body, reservation)
                    }
                    Err(error) if error.is(rtdb_types::AnomalyKind::MissingObject) => Ok(Vec::new()),
                    Err(error) => Err(error),
                }
            }).collect::<Result<Vec<_>>>()
        }).await?;
        for (trie, artefacts) in staged.values_mut().zip(artefacts) {
            trie.artefacts = artefacts;
        }
        Ok(())
    }

    async fn staged_table_artefacts(&self, entry: &rtdb_format::catalog::TableEntry, index: BlockIndex)
        -> Result<Option<Vec<rtdb_format::log::proto::ArtefactRecord>>> {
        let key = ObjectKey::new(entry.slug.block_key(index)?)?;
        let size = match self.store.head_fresh(&key).await {
            Ok(object) => usize::try_from(object.size).map_err(|_| invalid("Staged table block size exceeds the allocation range"))?,
            Err(rtdb_storage::Error::MissingObject(_)) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let reservation = self.reserve_decode(size)?;
        let bytes = self.store.get_fresh_exact(&key, size).await?;
        decode_staged_table_artefacts(&entry.table, index, &bytes, reservation).map(Some)
    }

    fn reserve_decode(&self, bytes: usize) -> Result<Arc<MemoryReservation>> {
        reserve_checkpoint_decode(&self.memory, bytes)
    }
}

/// Parallel staging holds every worker's tables at once against the budget that ingest also draws on.
/// Capping it at half the room left when it starts keeps the rest for concurrent reservations;
/// a worker that reaches the cap falls back to serial staging.
fn parallel_staging_budget(memory: &Arc<MemoryBudget>) -> Arc<MemoryBudget> {
    memory.scope_with_limit(memory.available_bytes() / 2)
}

fn reserve_checkpoint_decode(memory: &Arc<MemoryBudget>, bytes: usize) -> Result<Arc<MemoryReservation>> {
    memory.reserve(bytes.checked_mul(16).and_then(|bytes| bytes.checked_add(65_536))
        .ok_or_else(|| invalid("Catalog allocation size overflow"))?)
}

fn decode_staged_table_artefacts(
    table: &rtdb_types::TableRef, index: BlockIndex, bytes: &[u8], reservation: Arc<MemoryReservation>,
) -> Result<Vec<rtdb_format::log::proto::ArtefactRecord>> {
    let stored = TableBlock::decode_reserved(bytes, reservation)?;
    let mut tries = l0_tries(index, &BTreeMap::from([(table.clone(), stored)]))?;
    let staged = tries.remove(table).and_then(|mut tries| tries.pop())
        .ok_or_else(|| invalid("Staged table block has no matching L0 notification"))?;
    Ok(staged.artefacts)
}

enum CheckpointPage<'a> {
    Batch(&'a arrow_array::RecordBatch),
    Encoded(&'a PreparedArrowPage),
}

fn write_node<'a>(node: &'a Arc<TrieNode>, pages: &'a BlockPages<'a>, prepared: Option<&'a PreparedPages<'a>>, memory: &'a Arc<MemoryBudget>, write: &'a mut (impl FnMut(CheckpointPage<'_>) -> Result<u64> + Send), metadata: &'a mut MetadataBuilder, retained: &'a mut Vec<Arc<MemoryReservation>>, cancellation: &'a CancellationToken, probe: &'a mut PrimaryProbe) -> BoxFuture<'a, Result<usize>> {
    Box::pin(async move {
    check_cancelled(cancellation)?;
    match node.as_ref() {
        TrieNode::Branch { children, .. } => {
            let mut offsets = [None; 4];
            for (slot, child) in offsets.iter_mut().zip(children) {
                if let Some(child) = child { *slot = Some(write_node(child, pages, prepared, memory, write, metadata, retained, cancellation, probe).await?); }
            }
            metadata.write_iid_branch(offsets)
        }
        TrieNode::Leaf(leaf) => {
            let (node, metadata_charge) = if let Some((encoded, statistics)) = prepared.and_then(|prepared| prepared.encoded(node)) {
                let mark = probe.mark();
                let bytes = write(CheckpointPage::Encoded(encoded))?;
                probe.wrote_page(mark, bytes, true);
                let mark = probe.mark();
                let result = metadata.write_prepared_leaf(statistics, memory)?;
                probe.wrote_statistics(mark, true);
                result
            } else {
                let mark = probe.mark();
                let rows = leaf.sorted_rows(pages.live_table())?;
                let batch = pages.copy(&rows)?;
                probe.gathered(mark);
                let mark = probe.mark();
                let bytes = write(CheckpointPage::Batch(batch.batch()))?;
                probe.wrote_page(mark, bytes, false);
                let mark = probe.mark();
                let earlier = prepared.and_then(|prepared| prepared.metadata(node));
                let result = match earlier {
                    Some(earlier) => metadata.write_prepared_leaf(earlier, memory)?,
                    None => metadata.write_leaf_reserved(batch.batch(), memory)?,
                };
                probe.wrote_statistics(mark, earlier.is_some());
                result
            };
            retained.push(metadata_charge);
            tokio::task::yield_now().await;
            Ok(node)
        }
    }
    })
}

fn write_file_page(writer: &mut Option<ArrowFileWriter>, temporary: &std::fs::File, memory: &Arc<MemoryBudget>, page: CheckpointPage<'_>, buffered: bool) -> Result<u64> {
    let CheckpointPage::Batch(page) = page else { return Err(invalid("File staging received a prepared segment page")); };
    if writer.is_none() {
        let file = temporary.try_clone().map_err(io_error)?;
        let schema = page.schema_ref();
        *writer = Some(if buffered {
            ArrowFileWriter::new_buffered_reserved(file, schema.as_ref(), memory)?
        } else {
            ArrowFileWriter::new_reserved(file, schema.as_ref(), memory)?
        });
    }
    writer.as_mut().expect("Opened page writer").write(page)?;
    Ok(0)
}

pub async fn stage_live_primary(
    live: &rtdb_index::LiveTable, memory: &Arc<MemoryBudget>, cancellation: &CancellationToken,
) -> Result<(CatalogTrie, std::fs::File, Bytes)> {
    let temporary = tempfile::tempfile().map_err(io_error)?;
    stage_live_primary_at(live, memory, cancellation, &temporary, false).await
}

pub async fn stage_live_primary_bytes(
    live: &rtdb_index::LiveTable, memory: &Arc<MemoryBudget>, cancellation: &CancellationToken,
) -> Result<(CatalogTrie, Bytes, Bytes)> {
    stage_segment_primary(live, None, memory, cancellation, &mut PrimaryProbe::default()).await
}

async fn stage_live_primary_at(
    live: &rtdb_index::LiveTable, memory: &Arc<MemoryBudget>, cancellation: &CancellationToken,
    temporary: &std::fs::File, buffered: bool,
) -> Result<(CatalogTrie, std::fs::File, Bytes)> {
    let mut writer = None;
    let mut metadata = MetadataBuilder::new(false, false);
    let mut retained = Vec::new();
    let pages = live.block_pages(memory)?;
    let mut write = |page: CheckpointPage<'_>| write_file_page(&mut writer, temporary, memory, page, buffered);
    write_node(live.trie().root(), &pages, None, memory, &mut write, &mut metadata, &mut retained, cancellation, &mut PrimaryProbe::default()).await?;
    let mut file = writer.ok_or_else(|| invalid("Nonempty primary produced no pages"))?.finish()?;
    let directory = PageDirectory::capture(&mut file, memory)?;
    let size = i64::try_from(file.metadata().map_err(io_error)?.len()).map_err(io_error)?;
    let charge = memory.reserve(metadata_serialization_bound(&metadata, &directory)?)?;
    let (metadata, summary) = metadata.finish()?;
    let mut trie = CatalogTrie::notification(TrieKey::l0(live.block_index())?, size, Some(summary))?;
    let (bytes, run_index) = metadata.write_run_index(&directory, Vec::new())?;
    trie.metadata_file_size = Some(bytes.len() as u64);
    trie.run_index = Some(run_index);
    Ok((trie, file, Bytes::from_owner(PrimaryMetadata { bytes, _charge: charge })))
}

async fn stage_segment_primary(live: &rtdb_index::LiveTable, prepared: Option<&PreparedLiveTable>, memory: &Arc<MemoryBudget>, cancellation: &CancellationToken, probe: &mut PrimaryProbe) -> Result<(CatalogTrie, Bytes, Bytes)> {
    let mut data = ArrowFileBuffer::new(memory)?;
    let mut metadata = MetadataBuilder::new(false, false);
    let mut retained = Vec::new();
    let encoded = async {
        let sink = &mut data;
        let (pages, mut writer) = probe.measure(PrimaryPhase::WriterSetup, || {
            let pages = live.block_pages(memory)?;
            let writer = ArrowFileEncoder::new(sink, pages.schema(), memory)?;
            Ok::<_, Anomaly>((pages, writer))
        })?;
        let earlier = prepared.and_then(|prepared| prepared.pages_for(&pages));
        let mut write = |page: CheckpointPage<'_>| {
            #[cfg(feature = "checkpoint-bench")]
            let start = writer.position();
            match page {
                CheckpointPage::Batch(batch) => writer.write(batch)?,
                CheckpointPage::Encoded(page) => writer.write_prepared(page)?,
            }
            #[cfg(feature = "checkpoint-bench")]
            return Ok(writer.position() - start);
            #[cfg(not(feature = "checkpoint-bench"))]
            Ok(0)
        };
        write_node(live.trie().root(), &pages, earlier.as_ref(), memory, &mut write, &mut metadata, &mut retained, cancellation, probe).await?;
        probe.measure(PrimaryPhase::WriterFinish, || writer.finish())?;
        Ok(())
    }.await;
    let (data, ()) = data.finish(encoded)?;
    let metadata_started = probe.mark();
    let directory = probe.measure(PrimaryPhase::Directory, || {
        #[cfg(feature = "checkpoint-bench")]
        match page_directory_mode() {
            PageDirectoryMode::Legacy => {
                return PageDirectory::capture_legacy_for_benchmark(&mut std::io::Cursor::new(data.as_ref()), memory);
            }
            PageDirectoryMode::Reader => {
                return PageDirectory::capture(&mut std::io::Cursor::new(data.as_ref()), memory);
            }
            PageDirectoryMode::Slice => (),
        }
        PageDirectory::capture_bytes(data.as_ref(), memory)
    })?;
    let (mut charge, bytes, summary, run_index) = probe.measure(PrimaryPhase::MetadataEncode, || {
        let charge = memory.reserve(metadata_serialization_bound(&metadata, &directory)?)?;
        let (metadata, summary) = metadata.finish()?;
        let (bytes, run_index) = metadata.write_run_index(&directory, Vec::new())?;
        Ok::<_, Anomaly>((charge, bytes, summary, run_index))
    })?;
    probe.wrote_metadata(metadata_started);
    let charge_mut = Arc::get_mut(&mut charge).expect("Segment writer owns its metadata bytes");
    if bytes.capacity() > charge_mut.bytes() { charge_mut.grow_to(bytes.capacity())?; }
    else { charge_mut.shrink_to(bytes.capacity())?; }
    let size = i64::try_from(data.len()).map_err(io_error)?;
    let mut notice = CatalogTrie::notification(TrieKey::l0(live.block_index())?, size, Some(summary))?;
    notice.metadata_file_size = Some(bytes.len() as u64);
    notice.run_index = Some(run_index);
    Ok((notice, data, Bytes::from_owner(PrimaryMetadata { bytes, _charge: charge })))
}

fn metadata_serialization_bound(metadata: &MetadataBuilder, directory: &PageDirectory) -> Result<usize> {
    metadata.serialization_bound()?.checked_add(directory.serialization_bound()?)
        .ok_or_else(|| invalid("Primary metadata allocation exceeds addressable memory"))
}

struct PrimaryMetadata {
    bytes: Vec<u8>,
    _charge: Arc<MemoryReservation>,
}

async fn stage_checkpoint_bytes(
    batch: &mut rtdb_storage::LocalPublicationBatch<'_>, key: ObjectKey, bytes: Vec<u8>,
    segment_memory: Option<&Arc<MemoryBudget>>,
) -> Result<()> {
    match segment_memory {
        Some(memory) => match memory.try_reserve(bytes.capacity()) {
            Some(charge) => batch.stage_segment_bytes([(key, Bytes::from_owner(PrimaryMetadata { bytes, _charge: charge }))])?,
            None => {
                let staged = batch.prepare_file(key).await?;
                staged.file().write_all(&bytes).map_err(io_error)?;
                staged.stage();
            }
        },
        None => batch.stage_bytes(key, Bytes::from(bytes)).await?,
    }
    Ok(())
}

#[cfg(test)]
#[tokio::test]
async fn segment_checkpoint_reuses_unchanged_pages_and_matches_file_staging() {
    use std::io::{Read, Seek};

    use rtdb_index::{PreparedLiveBlock, TransactionBuffer};
    use rtdb_types::{Interval, StructFields, TableRef, TransactionKey, TxId, Value};

    let memory = MemoryBudget::new(128 << 20);
    let state = PartitionState::empty(TrieConfig::new(4, 12).unwrap()).unwrap();
    let table = TableRef::new("public", "checkpoint_docs");
    let append = |tx_id, ids: std::ops::Range<i64>| {
        let key = TransactionKey { tx_id: TxId(tx_id), system_time: Timestamp(tx_id + 100) };
        let mut tx = TransactionBuffer::new(state.value().snapshot(), key, Arc::clone(&memory)).unwrap();
        for id in ids {
            let nested = Value::Struct(StructFields::from([("value".into(), Value::I64(id))]));
            tx.put(table.clone(), StructFields::from([("_id".into(), Value::I64(id)), ("nested".into(), nested)]), Interval::ALL).unwrap();
        }
        state.apply(&tx.stage().unwrap()).unwrap();
    };
    append(0, 0..64);
    let old = state.value();
    let warm = PreparedLiveBlock::prepare(old.live(), None, &memory, || false);
    drop(old);
    append(1, 64..65);
    let value = state.value();
    let live = &value.live().tables()[&table];
    let prepared = warm.table(&table).unwrap();
    let pages = live.block_pages(&memory).unwrap();
    let earlier = prepared.pages_for(&pages).unwrap();
    fn count(node: &Arc<TrieNode>, cache: &PreparedPages<'_>) -> (usize, usize) {
        match node.as_ref() {
            TrieNode::Branch { children, .. } => children.iter().flatten().map(|child| count(child, cache))
                .fold((0, 0), |(cached, fresh), (c, f)| (cached + c, fresh + f)),
            TrieNode::Leaf(_) if cache.encoded(node).is_some() => (1, 0),
            TrieNode::Leaf(_) => (0, 1),
        }
    }
    let (cached, fresh) = count(live.trie().root(), &earlier);
    assert!(cached > 0 && fresh > 0);

    let cancellation = CancellationToken::new();
    let (notice, data, metadata) = stage_segment_primary(live, Some(prepared), &memory, &cancellation, &mut PrimaryProbe::default()).await.unwrap();
    let constrained = memory.scope_with_limit(data.len());
    let refusal = stage_segment_primary(live, Some(prepared), &constrained, &cancellation, &mut PrimaryProbe::default()).await.unwrap_err();
    assert_eq!(refusal.code, "rtdb/memory-budget-exceeded");
    assert_eq!(constrained.used_bytes(), 0);
    let (expected_notice, mut file, expected_metadata) = stage_live_primary(live, &memory, &cancellation).await.unwrap();
    file.rewind().unwrap();
    let mut expected_data = Vec::new();
    file.read_to_end(&mut expected_data).unwrap();
    assert_eq!(data.as_ref(), expected_data);
    assert_eq!(metadata, expected_metadata);
    assert_eq!(notice, expected_notice);
}

impl AsRef<[u8]> for PrimaryMetadata {
    fn as_ref(&self) -> &[u8] { &self.bytes }
}

fn l0_details<'a>(block: &'a TableBlock, key: &'a str) -> impl Iterator<Item = &'a proto::TrieDetails> {
    block.trie_details().filter(move |detail| detail.trie_key.as_deref().is_some_and(|recorded| recorded.eq_ignore_ascii_case(key)))
}

pub(crate) fn l0_tries(index: BlockIndex, tables: &BTreeMap<rtdb_types::TableRef, TableBlock>) -> Result<BTreeMap<rtdb_types::TableRef, Vec<CatalogTrie>>> {
    let key = TrieKey::l0(index)?;
    let wire_key = key.to_string();
    let mut result = BTreeMap::new();
    for (table, block) in tables {
        let mut notification = None;
        for detail in l0_details(block, &wire_key) {
            let recorded: TrieKey = detail.trie_key.as_deref().unwrap_or_default().parse()?;
            if recorded != key { return Err(invalid("Recovered L0 key does not describe this block")); }
            let summary = detail.trie_metadata.as_ref().map(|summary| proto::TrieMetadata {
                temporal_metadata: summary.temporal_metadata.clone(), row_count: summary.row_count,
            });
            let mut trie = CatalogTrie::notification(key.clone(), detail.data_file_size.unwrap_or_default(), summary)?;
            trie.metadata_file_size = detail.metadata_file_size.filter(|size| *size > 0);
            trie.run_index = CatalogTrie::from_proto(detail)?.run_index;
            trie.published_files = detail.published_files.clone();
            trie.artefacts = detail.artefacts.clone();
            if let Some(root) = block.as_proto().entity_directory.as_ref().filter(|root| root.through_block() == index.0) {
                let previous = block.as_proto().retired_entity_directories.iter().max_by_key(|root| root.through_block());
                trie.artefacts.push(proto::EntityDirectoryChange { root: Some(root.clone()),
                    replaces_root: previous.and_then(|root| root.root.clone()) }.to_artefact()?);
            }
            for run in block.as_proto().search_runs.iter().filter(|run| run.blocks == [index.0]) {
                if trie.artefacts.iter().any(|record| rtdb_format::term_directory::sealed_change(record)
                    .is_some_and(|change| change.run.as_ref() == Some(run))) { continue; }
                trie.artefacts.push(proto::SearchRunChange { run: Some(run.clone()), ..Default::default() }.to_artefact()?);
            }
            if notification.as_ref().is_some_and(|existing| existing != &trie) {
                return Err(invalid("Conflicting L0 notifications for one table and block"));
            }
            notification = Some(trie);
        }
        if let Some(notification) = notification { result.insert(table.clone(), vec![notification]); }
    }
    Ok(result)
}

pub(crate) fn validate_boundary(catalog: &BlockCatalog, prepared: &BlockPreparation, boundary: &ReplicaRecord) -> Result<()> {
    let ReplicaBody::BlockBoundary(message) = &boundary.envelope.message else { return Err(invalid("Block validation requires a boundary")); };
    if catalog.block_index() != prepared.block_index() || catalog.latest_completed_tx() != prepared.value().live().latest_completed_tx()
        || catalog.boundary_replica_position() != Some(boundary.metadata.position)
        || catalog.boundary_term() != boundary.envelope.term || catalog.boundary_term_sequence() != boundary.envelope.term_sequence
        || catalog.as_proto().latest_processed_msg_id != message.latest_processed_msg_id
        || catalog.external_source_token() != message.external_source_token.as_deref() {
        return Err(invalid("Published block does not describe the retained boundary"));
    }
    Ok(())
}

fn invalid(message: impl Into<String>) -> Anomaly { Anomaly::fault("rtdb.replication/invalid-block", message) }
fn serving_checkpoint_id(key: &str) -> Result<ObjectId> {
    let id: ObjectId = key.parse()?;
    if id.kind != ObjectKind::File { return Err(invalid("Invalid serving checkpoint object kind")); }
    Ok(id)
}
fn io_error(error: impl std::fmt::Display) -> Anomaly { Anomaly::fault("rtdb.replication/block-io", error.to_string()) }
fn check_cancelled(cancellation: &CancellationToken) -> Result<()> { if cancellation.is_cancelled() { Err(crate::progress::cancelled()) } else { Ok(()) } }

#[cfg(test)]
mod parallel_staging_budget_tests {
    use super::*;

    #[test]
    fn parallel_staging_leaves_half_the_remaining_budget_to_concurrent_reservations() {
        let memory = MemoryBudget::new(1_000);
        let _ingest = memory.reserve(200).unwrap();
        let staging = parallel_staging_budget(&memory);
        let _staged = staging.reserve(400).unwrap();
        assert_eq!(staging.reserve(1).unwrap_err().code, "rtdb/memory-budget-exceeded");
        assert!(memory.reserve(400).is_ok());
    }
}

#[cfg(test)]
mod naming_epoch_tests {
    use super::*;

    #[test]
    fn an_upload_names_its_catalog_epoch_only_once_a_later_epoch_has_started() {
        for (epoch, recorded) in [(None, None), (Some(0), None), (Some(2), Some(2))] {
            let catalog = BlockCatalog::from_proto(block_pb::Block { latest_processed_msg_id: Some(-1), boundary_replica_msg_id: Some(-1), term_id: Some(0), block_index: Some(1), naming_epoch: epoch, ..Default::default() }).unwrap();
            assert_eq!(uploaded_naming_epoch(&catalog), recorded);
            let upload = ReplicaBody::BlockUploaded(proto::BlockUploaded { block_index: Some(1), naming_epoch: recorded, ..Default::default() });
            assert_eq!(rtdb_format::envelope::replica_uses_extension(&upload), recorded.is_some());
        }
    }
}

#[cfg(test)]
mod latest_stored_block_tests {
    use std::{ops::Range, path::Path, sync::atomic::{AtomicUsize, Ordering}};
    use async_trait::async_trait;
    use rtdb_storage::{MemoryStore, StoredObject};
    use super::*;

    #[derive(Default)]
    struct CountingStore { inner: MemoryStore, lists: AtomicUsize, heads: AtomicUsize }
    #[async_trait]
    impl ObjectStore for CountingStore {
        async fn head(&self, key: &ObjectKey) -> rtdb_storage::Result<StoredObject> { self.heads.fetch_add(1, Ordering::SeqCst); self.inner.head(key).await }
        async fn get(&self, key: &ObjectKey) -> rtdb_storage::Result<Bytes> { self.inner.get(key).await }
        async fn get_range(&self, key: &ObjectKey, range: Range<u64>) -> rtdb_storage::Result<Bytes> { self.inner.get_range(key, range).await }
        async fn put(&self, key: &ObjectKey, bytes: Bytes) -> rtdb_storage::Result<()> { self.inner.put(key, bytes).await }
        async fn put_file(&self, key: &ObjectKey, source: &Path) -> rtdb_storage::Result<()> { self.inner.put_file(key, source).await }
        async fn list(&self, directory: Option<&ObjectKey>) -> rtdb_storage::Result<Vec<StoredObject>> { self.lists.fetch_add(1, Ordering::SeqCst); self.inner.list(directory).await }
        async fn delete(&self, key: &ObjectKey) -> rtdb_storage::Result<()> { self.inner.delete(key).await }
    }

    async fn upload(store: &CountingStore, index: i64) {
        store.put(&ObjectKey::new(block_key(BlockIndex(index)).unwrap()).unwrap(), Bytes::from_static(b"block")).await.unwrap();
    }

    #[tokio::test]
    async fn a_known_block_is_probed_forward_without_listing_the_store() {
        let store = CountingStore::default();
        assert_eq!(latest_stored_block(&store, None).await.unwrap(), None);
        assert_eq!(store.lists.load(Ordering::SeqCst), 1, "no knowledge lists");
        for index in 0..4 { upload(&store, index).await; }
        assert_eq!(latest_stored_block(&store, Some(BlockIndex(1))).await.unwrap(), Some(BlockIndex(3)));
        assert_eq!(latest_stored_block(&store, Some(BlockIndex(3))).await.unwrap(), Some(BlockIndex(3)));
        assert_eq!(store.lists.load(Ordering::SeqCst), 1, "a stored known block needs no listing");
        assert_eq!(store.heads.load(Ordering::SeqCst), 4 + 2, "one head for the known block and one per block after it");
    }

    #[tokio::test]
    async fn a_known_block_no_longer_stored_falls_back_to_listing() {
        let store = CountingStore::default();
        for index in 5..8 { upload(&store, index).await; }
        assert_eq!(latest_stored_block(&store, Some(BlockIndex(1))).await.unwrap(), Some(BlockIndex(7)));
        assert_eq!(latest_stored_block(&store, Some(BlockIndex(-1))).await.unwrap(), Some(BlockIndex(7)));
        assert_eq!(store.lists.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn listing_ignores_block_basenames_outside_the_canonical_root_keys() {
        let store = CountingStore::default();
        for key in ["blocks/staged/b0b.binpb", "blocks/b0A.binpb"] {
            store.put(&ObjectKey::new(key).unwrap(), Bytes::from_static(b"unpublished")).await.unwrap();
        }
        assert_eq!(latest_stored_block(&store, None).await.unwrap(), None);
        upload(&store, 7).await;
        assert_eq!(latest_stored_block(&store, Some(BlockIndex(1))).await.unwrap(), Some(BlockIndex(7)));
    }
}
