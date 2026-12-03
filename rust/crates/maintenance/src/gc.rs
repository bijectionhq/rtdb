use crate::retirement_intent::{self, FileRelease, PendingRetirement};
use crate::{
    ArtefactPublisher, CycleWorker, SnapshotSource, TableRetirements, TrieDeletionPublisher,
};
use async_trait::async_trait;
use futures::{StreamExt, stream};
use rtdb_format::{
    catalog::{BlockCatalog, TableEntry},
    keys::{
        ArtefactOwner, PartGroup, TrieKey, block_index_from_key, block_key, oversized_block_index,
    },
    log::proto::{
        ArtefactEntry, ArtefactsAdded, ArtefactsRemoved, PublishedObjectVersion, SearchRunChange,
    },
};
use rtdb_index::{PartitionState, TrieCatalog, TrieCollection};
use rtdb_storage::{
    IoRegion, ObjectKey, ObjectStore,
    reclaim::{
        deletion::ReclamationDeleter,
        kernel::{Edges, Epoch, Name, Position},
        ledger::{CasOutcome, CommittedGrant, GrantOutcome, ReclamationLedger},
        names::ObjectCoordinate,
    },
};
use rtdb_types::{Anomaly, BlockIndex, CatalogCut, ReplicaPosition, Result, TableRef, Timestamp};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{OnceCell, Semaphore};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug)]
pub struct GarbageConfig {
    /// The garbage window, as in XTDB: a superseded trie is collected only once it was superseded at or before the
    /// latest completed transaction of the oldest of the newest `blocks_to_keep` blocks, less `garbage_lifetime`.
    /// Readers register nothing, so a read of a catalog older than the window may find its files gone.
    /// Search runs and entity and term directory pages follow the same window, from the supersession time the catalog
    /// records for each.
    pub blocks_to_keep: usize,
    /// Signed, as XTDB's `java.time.Duration`: a negative lifetime moves the threshold past that transaction.
    pub garbage_lifetime: chrono::TimeDelta,
    pub table_parallelism: usize,
    pub delete_parallelism: usize,
    pub chunk_size: usize,
}

impl Default for GarbageConfig {
    fn default() -> Self { Self { blocks_to_keep: 10, garbage_lifetime: chrono::TimeDelta::hours(24), table_parallelism: 8, delete_parallelism: 64, chunk_size: 1024 } }
}

/// The garbage lifetime in whole microseconds, rounded towards positive infinity so a sub-microsecond lifetime never
/// shortens the window; `None` where it exceeds the timestamp range.
fn lifetime_micros(lifetime: chrono::TimeDelta) -> Option<i64> {
    let nanos = i128::from(lifetime.num_seconds()) * 1_000_000_000 + i128::from(lifetime.subsec_nanos());
    i64::try_from(nanos.div_euclid(1000) + i128::from(nanos.rem_euclid(1000) != 0)).ok()
}

impl GarbageConfig {
    fn validate(&self) -> Result<()> {
        if self.blocks_to_keep == 0 || self.table_parallelism == 0 || self.delete_parallelism == 0 || self.chunk_size == 0 || self.chunk_size > 1024 {
            return Err(crate::invalid("Garbage collection requires positive retention and concurrency, with at most 1024 trie keys per chunk"));
        }
        Ok(())
    }
}

pub trait CollectionObserver: Send + Sync {
    fn table_failed(&self, table: Option<&TableRef>, error: &Anomaly);
    /// The time taken to delete one collected trie's files, as XTDB's `xtdb.gc.tries.delete.timer`.
    fn trie_deleted(&self, _elapsed: Duration) {}
    /// The time taken to delete one collected block file, as XTDB's `xtdb.gc.block_files.delete.timer`.
    fn block_file_deleted(&self, _elapsed: Duration) {}
    /// The time taken to delete one collected table block file, as XTDB's `xtdb.gc.table_block_files.delete.timer`.
    fn table_block_file_deleted(&self, _elapsed: Duration) {}
    /// The time taken to delete one collected offloaded payload, as XTDB's `xtdb.gc.offloaded_payloads.delete.timer`.
    fn offloaded_payload_deleted(&self, _elapsed: Duration) {}
}

pub fn block_is_garbage(block: BlockIndex, latest: BlockIndex, keep: usize) -> bool {
    crate::retention::block_is_eligible(block.0, latest.0, keep)
}

fn direct_child<'a>(key: &'a str, directory: &str) -> Option<&'a str> {
    let name = key.strip_prefix(directory)?.strip_prefix('/')?;
    (!name.contains('/')).then_some(name)
}

fn checkpoint_index(name: &str) -> Option<BlockIndex> {
    let index = block_index_from_key(name).ok()?;
    (block_key(index).ok()?.strip_prefix("blocks/")? == name).then_some(index)
}

/// Acquires the writer's publication lock and captures the applied history.
#[async_trait]
pub trait ReclamationHistory: Send + Sync {
    async fn lock_head(&self) -> Result<Box<dyn ReclamationHead + '_>>;
}

/// The applied history with its writer publication lock still held.
#[async_trait]
pub trait ReclamationHead: Send + Sync {
    fn epoch(&self) -> Epoch;
    fn position(&self) -> Position;
    fn edges(&self) -> &(dyn Edges + Sync);

    /// Idempotently appends missing mirrors under this writer tenure and confirms application.
    /// The append and read-back use the held publication lock.
    async fn ensure_mirrored(&mut self, grants: &[CommittedGrant]) -> Result<()>;
}

/// One database's reclamation cycle, called by the writer's maintenance driver.
pub struct ReclamationCollector {
    history: Arc<dyn ReclamationHistory>,
    ledger: Arc<ReclamationLedger>,
    store: Arc<dyn ObjectStore>,
    deleter: ReclamationDeleter,
}

impl ReclamationCollector {
    /// All collaborators must address the same database residence.
    pub fn new(
        history: Arc<dyn ReclamationHistory>,
        ledger: Arc<ReclamationLedger>,
        store: Arc<dyn ObjectStore>,
    ) -> Self {
        let deleter = ReclamationDeleter::new(&ledger, Arc::clone(&store));
        Self {
            history,
            ledger,
            store,
            deleter,
        }
    }

    /// Supplies positive listing evidence for late uploads at previously settled allocations.
    pub async fn sweep_orphans(&self, cancellation: &CancellationToken) -> Result<()> {
        let prefix = ObjectKey::new("~objects")?;
        let objects = self.store.list(Some(&prefix)).await?;
        let discovered = objects
            .into_iter()
            .filter_map(|object| {
                ObjectCoordinate::from_listing(&object.key, self.ledger.database())
            })
            .collect::<Vec<_>>();
        self.run_cycle(&discovered, cancellation).await
    }

    async fn run_cycle(
        &self,
        discovered: &[ObjectCoordinate],
        cancellation: &CancellationToken,
    ) -> Result<()> {
        let grants = loop {
            if cancellation.is_cancelled() {
                return Err(crate::closed());
            }
            let mut head = self.history.lock_head().await?;
            let snapshot = self.ledger.read().await?;
            if snapshot.state().head() != head.position() {
                return Err(Anomaly::fault(
                    "rtdb.maintenance/reclaim-head",
                    "Reclamation needs the ledger folded through the locked applied head",
                ));
            }
            let mut pending = snapshot
                .pending_grants()
                .filter(|grant| matches!(grant.grant().name(), Name::Obj(..)))
                .map(|grant| (grant.grant().name().clone(), grant))
                .collect::<BTreeMap<_, _>>();
            for coordinate in discovered {
                if let Some(grant) = snapshot.retry_grant(&coordinate.name())
                    && coordinate
                        .recorded_digest()
                        .is_none_or(|digest| grant.grant().digest() == Some(digest))
                {
                    pending.insert(grant.grant().name().clone(), grant);
                }
            }
            let candidates = snapshot
                .state()
                .allocations()
                .map(|(name, _)| name)
                .filter(|name| matches!(name, Name::Obj(..)))
                .cloned()
                .collect::<Vec<_>>();
            match snapshot
                .grant(head.epoch(), head.edges(), &candidates)
                .await?
            {
                GrantOutcome::Committed { grants, .. } => {
                    pending.extend(
                        grants
                            .into_iter()
                            .map(|grant| (grant.grant().name().clone(), grant)),
                    );
                }
                GrantOutcome::NoEligibleObjects => {}
                GrantOutcome::Conflict => continue,
            }
            let grants = pending.into_values().collect::<Vec<_>>();
            if !grants.is_empty() {
                head.ensure_mirrored(&grants).await?;
            }
            break grants;
        };
        let mut failure = None;
        for grant in &grants {
            if cancellation.is_cancelled() {
                return Err(crate::closed());
            }
            if let Err(error) = self.settle_grant(grant, cancellation).await {
                failure.get_or_insert(error);
            }
        }
        failure.map_or(Ok(()), Err)
    }

    async fn settle_grant(
        &self,
        grant: &CommittedGrant,
        cancellation: &CancellationToken,
    ) -> Result<()> {
        let deletion = self.deleter.delete_grant(grant).await?;
        loop {
            let snapshot = self.ledger.read().await?;
            if snapshot.state().is_settled(grant.grant().name()) {
                return Ok(());
            }
            match snapshot.settle(&deletion).await? {
                CasOutcome::Committed { .. } => return Ok(()),
                CasOutcome::Conflict if cancellation.is_cancelled() => return Err(crate::closed()),
                CasOutcome::Conflict => {}
            }
        }
    }
}

#[async_trait]
impl CycleWorker for ReclamationCollector {
    async fn collect(&self, cancellation: &CancellationToken) -> Result<()> {
        self.run_cycle(&[], cancellation).await
    }
}

pub struct TrieCollector {
    directory: Option<(Arc<dyn ArtefactPublisher>, rtdb_types::StorageVersion, rtdb_types::StorageEpoch)>,
    search: Option<(Arc<dyn ArtefactPublisher>, rtdb_types::StorageVersion, rtdb_types::StorageEpoch)>,
    retirements: Option<Arc<dyn TableRetirements>>,
    store: Arc<dyn ObjectStore>,
    partition: Arc<PartitionState>,
    publisher: Arc<dyn TrieDeletionPublisher>,
    observer: Arc<dyn CollectionObserver>,
    config: GarbageConfig,
}

impl TrieCollector {
    pub fn new(store: Arc<dyn ObjectStore>, partition: Arc<PartitionState>, publisher: Arc<dyn TrieDeletionPublisher>,
        observer: Arc<dyn CollectionObserver>, config: GarbageConfig) -> Result<Self> {
        config.validate()?;
        Ok(Self { search: None, directory: None, retirements: None, store, partition, publisher, observer, config })
    }

    pub fn with_search(mut self, publisher: Arc<dyn ArtefactPublisher>, version: rtdb_types::StorageVersion, epoch: rtdb_types::StorageEpoch) -> Self {
        self.search = Some((publisher, version, epoch));
        self
    }

    pub fn with_retirements(mut self, retirements: Arc<dyn TableRetirements>) -> Self {
        self.retirements = Some(retirements);
        self
    }

    /// Publishes the retirement of every due table, in chunks; their tries become garbage for later cycles to collect.
    async fn retire_due_tables(&self, retirements: &dyn TableRetirements, cancellation: &CancellationToken) -> Result<()> {
        let Some((tables, as_of)) = retirements.due(cancellation).await? else { return Ok(()); };
        for chunk in tables.chunks(self.config.chunk_size) {
            if cancellation.is_cancelled() { return Err(crate::closed()); }
            retirements.retire(chunk.to_vec(), as_of).await?;
        }
        Ok(())
    }

    pub fn with_entity_directories(mut self, publisher: Arc<dyn ArtefactPublisher>, version: rtdb_types::StorageVersion,
        epoch: rtdb_types::StorageEpoch) -> Self {
        self.directory = Some((publisher, version, epoch));
        self
    }

    pub async fn default_garbage_as_of(&self) -> Result<Option<Timestamp>> {
        self.garbage_as_of_through(self.partition.value().table_catalog().block_index()).await
    }

    async fn garbage_as_of_through(&self, latest: Option<BlockIndex>) -> Result<Option<Timestamp>> {
        let Some(latest) = latest else { return Ok(None); };
        IoRegion::reading_recovery(self.store.as_ref(), async {
            let directory = ObjectKey::new("blocks")?;
            let mut blocks: Vec<_> = self.store.list(Some(&directory)).await?.into_iter().filter_map(|object| {
                let index = checkpoint_index(direct_child(object.key.as_str(), directory.as_str())?)?;
                (index <= latest).then_some((index, object.key))
            }).collect();
            let Some(distance) = blocks.len().checked_sub(self.config.blocks_to_keep) else { return Ok(None); };
            let (index, key) = blocks.select_nth_unstable_by_key(distance, |(index, _)| *index).1;
            let bytes = match self.store.get_fresh(key).await {
                Ok(bytes) => bytes,
                Err(rtdb_storage::Error::MissingObject(_)) => return Ok(None),
                Err(error) => return Err(error.into()),
            };
            let block = BlockCatalog::decode(&bytes)?;
            if block.block_index() != *index { return Err(crate::invalid("Block filename and payload index differ")); }
            let Some(tx) = block.latest_completed_tx() else { return Ok(None); };
            let duration = lifetime_micros(self.config.garbage_lifetime).ok_or_else(|| crate::invalid("Garbage lifetime exceeds timestamp range"))?;
            Ok(Some(Timestamp(tx.system_time.0.checked_sub(duration).ok_or_else(|| crate::invalid("Garbage lifetime exceeds timestamp range"))?)))
        }).await
    }

    pub async fn collect_as_of(&self, as_of: Timestamp, cancellation: &CancellationToken) -> Result<()> {
        self.collect_cycle(Arc::new(self.partition.trie_collection()), Some(as_of), cancellation).await
    }

    async fn collect_cycle(&self, collection: Arc<TrieCollection>, as_of: Option<Timestamp>, cancellation: &CancellationToken) -> Result<()> {
        if cancellation.is_cancelled() { return Err(crate::closed()); }
        let cut = collection.current().snapshot().catalog_cut();
        if self.store.defers_trie_releases() && cut.is_none() { return Ok(()); }
        let release = FileRelease {
            slots: Arc::new(Semaphore::new(self.config.delete_parallelism)),
            cancellation: cancellation.clone(),
        };
        if let Some(cut) = cut
            && let Err(error) = IoRegion::retaining(collection.clone(), retirement_intent::resume(
                self.store.as_ref(), self.publisher.as_ref(), collection.current(), cut, &release,
            )).await
        {
            if cancellation.is_cancelled() { return Err(crate::closed()); }
            self.observer.table_failed(None, &error);
            return Ok(());
        }
        if let Some(retirements) = &self.retirements
            && let Err(error) = self.retire_due_tables(retirements.as_ref(), cancellation).await
        {
            if cancellation.is_cancelled() { return Err(crate::closed()); }
            self.observer.table_failed(None, &error);
        }
        let Some(as_of) = as_of else { return Ok(()); };
        let oldest_checkpoint = OnceCell::new();
        let tables: Vec<_> = collection.current().table_catalog().entries().cloned().collect();
        let tasks = stream::iter(tables).map(|entry| {
            let release = release.clone();
            let collection = Arc::clone(&collection);
            let oldest_checkpoint = &oldest_checkpoint;
            async move {
                let mut eligible = collection.eligible(&entry.table, as_of);
                let receipt_l0 = self.store.releases_receipt_l0() && entry.table.stores_expiring_transaction_metadata();
                if receipt_l0 {
                    eligible.extend(collection.eligible_receipt_l0(&entry.table, as_of).cloned());
                } else {
                    eligible.extend(collection.eligible_l0_artefacts(&entry.table, as_of).cloned());
                }
                // Every candidate was superseded at or before the garbage-as-of horizon, which is the only protection a
                // reader has, as in XTDB: no reader registers its catalog, and a read of a catalog older than the window
                // may find its files gone.
                let (seals, keys): (Vec<_>, Vec<_>) = eligible.into_iter()
                    .partition(|key| key.level() == 0 && !receipt_l0);
                let groups = finished_groups(collection.current().trie_catalog(), &entry.table, &keys);
                let result = IoRegion::retaining(collection.clone(), async {
                    self.collect_table(&entry, &keys, &groups, cut, collection.current().trie_catalog(), &release).await?;
                    self.collect_search_seals(&entry, &seals, cut, collection.current().trie_catalog(), cancellation).await?;
                    self.collect_pending_search(&entry, collection.current().trie_catalog(), collection.current().table_catalog().block_index(), cancellation).await?;
                    self.collect_search_runs(&entry, &collection, as_of, cut, cancellation).await?;
                    self.collect_entity_directory_pages(&entry, &collection, as_of, cut, cancellation).await?;
                    self.collect_term_directory_pages(&entry, &collection, as_of, cut, cancellation).await?;
                    self.prune_search_tombstones(&entry, &collection, cut, oldest_checkpoint, cancellation).await
                }).await;
                if let Err(error) = &result { if !cancellation.is_cancelled() { self.observer.table_failed(Some(&entry.table), error); } }
            }
        });
        tasks.buffer_unordered(self.config.table_parallelism).for_each(|_| async {}).await;
        if cancellation.is_cancelled() { Err(crate::closed()) } else { Ok(()) }
    }

    /// Releases the pages of retired entity directories superseded at or before `as_of`, then publishes their removal.
    async fn collect_entity_directory_pages(&self, entry: &TableEntry, collection: &rtdb_index::TrieCollection, as_of: Timestamp,
        cut: Option<CatalogCut>, cancellation: &CancellationToken) -> Result<()> {
        use rtdb_format::{cow_tree, entity_directory, log::proto::EntityDirectoryChange};
        let Some((publisher, version, epoch)) = &self.directory else { return Ok(()); };
        if !self.store.supports_directory_page_release() { return Ok(()); }
        let table = &entry.table;
        let catalog = collection.current().trie_catalog();
        let retired = catalog.retired_entity_directories(table).map(|receipt| Ok((receipt, receipt.reference()?)))
            .collect::<Result<Vec<_>>>()?;
        if retired.is_empty() { return Ok(()); }
        let mut held = collection.held_entity_directories(table).map(|root| root.reference()).collect::<Result<Vec<_>>>()?;
        if let Some(latest) = collection.current().table_catalog().block_index() {
            let directory = ObjectKey::new(format!("{}/blocks", entry.slug.table_prefix()))?;
            for checkpoint in self.store.list(Some(&directory)).await? {
                if cancellation.is_cancelled() { return Err(crate::closed()); }
                let Some(block) = direct_child(checkpoint.key.as_str(), directory.as_str()).and_then(checkpoint_index)
                    else { continue; };
                if block >= latest { continue; }
                let size = usize::try_from(checkpoint.size).map_err(crate::invalid)?;
                let bytes = match self.store.get_fresh_exact(&checkpoint.key, size).await {
                    Ok(bytes) => bytes,
                    Err(rtdb_storage::Error::MissingObject(_)) => continue,
                    Err(error) => return Err(error.into()),
                };
                let checkpoint = rtdb_format::catalog::TableBlock::decode(&bytes)?;
                if let Some(root) = &checkpoint.as_proto().entity_directory {
                    held.push(root.reference()?);
                }
            }
        }
        let roots: BTreeSet<_> = held.iter().map(|root| root.digest).collect();
        let eligible: BTreeSet<_> = retired.iter()
            .filter(|(receipt, root)| !roots.contains(&root.digest) && receipt.superseded_at() <= as_of.0)
            .map(|(_, root)| root.digest).collect();
        if eligible.is_empty() { return Ok(()); }
        let prefix = entity_directory::prefix(&entry.slug);
        let pages = rtdb_storage::cow_pages::FreshPages { store: self.store.as_ref(), prefix: &prefix };
        let mut reachable = BTreeSet::new();
        let leased = retired.iter().map(|(_, root)| root).filter(|root| !eligible.contains(&root.digest));
        for (root, retired) in held.iter().map(|root| (root, false)).chain(leased.map(|root| (root, true))) {
            if cancellation.is_cancelled() { return Err(crate::closed()); }
            if !reachable.contains(&root.digest) {
                // A collector that restarted sees a partly released root as newly retired.
                let pages = if retired { cow_tree::reachable_present(&pages, root).await? } else { cow_tree::reachable(&pages, root).await? };
                reachable.extend(pages);
            }
        }
        let mut entries = Vec::new();
        for (receipt, root) in retired.into_iter().filter(|(_, root)| eligible.contains(&root.digest)) {
            if cancellation.is_cancelled() { return Err(crate::closed()); }
            let keys = cow_tree::retirement_order(&pages, &root, &reachable).await?.into_iter()
                .map(|digest| ObjectKey::new(cow_tree::page_key(&prefix, digest))).collect::<std::result::Result<Vec<_>, _>>()?;
            if self.store.release_entity_directory_pages(&keys, cut).await? < keys.len() { continue; }
            let key = TrieKey::l0(BlockIndex(receipt.through_block()))?;
            let root = rtdb_format::log::proto::EntityDirectoryRoot { superseded_at: None, ..receipt.clone() };
            let record = EntityDirectoryChange { root: Some(root), replaces_root: None }.to_artefact()?;
            entries.push(ArtefactEntry { trie_key: Some(key.to_string()), record: Some(record) });
            if entries.len() >= self.config.chunk_size { break; }
        }
        if !entries.is_empty() {
            publisher.remove(ArtefactsRemoved { storage_version: Some(version.0), storage_epoch: Some(epoch.0),
                table_name: Some(table.schema_and_table()), entries, source_msg_id: None }).await?;
        }
        Ok(())
    }

    /// Releases the pages of retired term directories superseded at or before `as_of`, then publishes their removal.
    /// Only pages reachable from a recorded root are ever released: a page no root names, as from a build that never
    /// published, is left in place, as XTDB leaves files its catalog never recorded.
    async fn collect_term_directory_pages(&self, entry: &TableEntry, collection: &rtdb_index::TrieCollection, as_of: Timestamp,
        cut: Option<CatalogCut>, cancellation: &CancellationToken) -> Result<()> {
        use rtdb_format::{cow_tree, term_directory};
        let Some((publisher, version, epoch)) = &self.search else { return Ok(()); };
        let table = &entry.table;
        let catalog = collection.current().trie_catalog();
        let retired = catalog.retired_term_directories(table)
            .map(|retired| Ok((retired, retired.root.as_ref().and_then(|root| root.page_root().transpose())
                .ok_or_else(|| crate::invalid("Retired term directory has no pages"))??)))
            .collect::<Result<Vec<_>>>()?;
        if retired.is_empty() { return Ok(()); }
        let mut held = collection.held_term_directories(table).filter_map(|root| root.page_root().transpose()).collect::<Result<Vec<_>>>()?;
        if let Some(latest) = collection.current().table_catalog().block_index() {
            let directory = ObjectKey::new(format!("{}/blocks", entry.slug.table_prefix()))?;
            for checkpoint in self.store.list(Some(&directory)).await? {
                if cancellation.is_cancelled() { return Err(crate::closed()); }
                let Some(block) = direct_child(checkpoint.key.as_str(), directory.as_str()).and_then(checkpoint_index)
                    else { continue; };
                if block >= latest { continue; }
                let size = usize::try_from(checkpoint.size).map_err(crate::invalid)?;
                let bytes = match self.store.get_fresh_exact(&checkpoint.key, size).await {
                    Ok(bytes) => bytes,
                    Err(rtdb_storage::Error::MissingObject(_)) => continue,
                    Err(error) => return Err(error.into()),
                };
                let checkpoint = rtdb_format::catalog::TableBlock::decode(&bytes)?;
                for root in &checkpoint.as_proto().term_directories {
                    if let Some(root) = root.page_root()? { held.push(root); }
                }
            }
        }
        let roots: BTreeSet<_> = held.iter().map(|root| root.digest).collect();
        let eligible: BTreeSet<_> = retired.iter()
            .filter(|(receipt, root)| !roots.contains(&root.digest) && receipt.superseded_at() <= as_of.0)
            .map(|(_, root)| root.digest).collect();
        if eligible.is_empty() { return Ok(()); }
        let prefix = term_directory::page_prefix(&entry.slug);
        let pages = rtdb_storage::cow_pages::FreshPages { store: self.store.as_ref(), prefix: &prefix };
        let mut reachable = BTreeSet::new();
        let waiting = retired.iter().map(|(_, root)| root).filter(|root| !eligible.contains(&root.digest));
        for (root, retired) in held.iter().map(|root| (root, false)).chain(waiting.map(|root| (root, true))) {
            if cancellation.is_cancelled() { return Err(crate::closed()); }
            if !reachable.contains(&root.digest) {
                let pages = if retired { cow_tree::reachable_present(&pages, root).await? } else { cow_tree::reachable(&pages, root).await? };
                reachable.extend(pages);
            }
        }
        let mut entries = Vec::new();
        for (receipt, root) in retired.into_iter().filter(|(_, root)| eligible.contains(&root.digest)) {
            if cancellation.is_cancelled() { return Err(crate::closed()); }
            let keys = cow_tree::retirement_order(&pages, &root, &reachable).await?.into_iter()
                .map(|digest| ObjectKey::new(cow_tree::page_key(&prefix, digest))).collect::<std::result::Result<Vec<_>, _>>()?;
            if self.store.release_entity_directory_pages(&keys, cut).await? < keys.len() { continue; }
            // The release names no trie; any valid key carries it.
            let key = TrieKey::l0(BlockIndex(0))?;
            entries.push(ArtefactEntry { trie_key: Some(key.to_string()), record: Some(receipt.to_release()?) });
            if entries.len() >= self.config.chunk_size { break; }
        }
        if !entries.is_empty() {
            publisher.remove(ArtefactsRemoved { storage_version: Some(version.0), storage_epoch: Some(epoch.0),
                table_name: Some(table.schema_and_table()), entries, source_msg_id: None }).await?;
        }
        Ok(())
    }

    async fn collect_search_seals(&self, entry: &TableEntry, seals: &[TrieKey], cut: Option<CatalogCut>, catalog: &TrieCatalog,
        cancellation: &CancellationToken) -> Result<()> {
        if seals.is_empty() { return Ok(()); }
        if self.store.defers_trie_releases() {
            let Some(cut) = cut else { return Ok(()); };
            if !self.store.advance_catalog_floor(cut).await? { return Ok(()); }
        }
        let prefix = ObjectKey::new(entry.slug.artefacts_prefix())?;
        let seals: BTreeSet<_> = seals.iter().collect();
        for object in self.store.list(Some(&prefix)).await? {
            if cancellation.is_cancelled() { return Err(crate::closed()); }
            let Some((ArtefactOwner::Trie(owner), kind, id, generation)) = entry.slug.parse_artefact_key(object.key.as_str()) else { continue; };
            if !seals.contains(&owner) { continue; }
            if kind == rtdb_format::entity_history::KIND || (kind == "search" && id.ends_with("f16w")) {
                if let Some(record) = catalog.trie(&entry.table, &owner).and_then(|trie| trie.artefact(&kind, &id, generation))
                    && self.store.permits_search_release(&object.key, record.published_version.as_ref(), cut).await?
                {
                    self.store.release_search_run(&object.key, record.published_version.as_ref(), cut).await?;
                }
            } else if kind == "search" && (id.ends_with("f15") || id.ends_with("f16h")) {
                self.store.delete(&object.key).await?;
            }
        }
        Ok(())
    }

    async fn collect_pending_search(&self, entry: &TableEntry, catalog: &TrieCatalog, durable: Option<BlockIndex>,
        cancellation: &CancellationToken) -> Result<()> {
        use rtdb_format::search_manifest::{MAX_PENDING_BYTES, SearchStagingOwner, StagedSearchRun, pending_prefix};
        use rtdb_storage::object_store::DrainedSearchUpload;
        let Some((publisher, version, epoch)) = &self.search else { return Ok(()); };
        let prefix = ObjectKey::new(pending_prefix(&entry.slug))?;
        let objects = self.store.list(Some(&prefix)).await?;
        let known = catalog.search_runs(&entry.table).chain(catalog.retired_search_runs(&entry.table).filter_map(|item| item.run.as_ref()))
            .map(|run| ObjectKey::new(run.pending_key(&entry.slug)?).map_err(Anomaly::from)).collect::<Result<BTreeSet<_>>>()?;
        let mut abandoned = Vec::new();
        for intent in objects {
            if cancellation.is_cancelled() { return Err(crate::closed()); }
            if known.contains(&intent.key) {
                self.store.delete(&intent.key).await?;
                continue;
            }
            let Ok(size) = usize::try_from(intent.size) else { continue; };
            if size > MAX_PENDING_BYTES { continue; }
            let bytes = match self.store.get_fresh_exact(&intent.key, size).await {
                Ok(bytes) => bytes,
                Err(rtdb_storage::Error::MissingObject(_)) => continue,
                Err(error) => return Err(error.into()),
            };
            let Ok(StagedSearchRun { mut run, owner: Some(owner) }) = StagedSearchRun::decode(&bytes) else { continue; };
            if run.pending_key(&entry.slug)? != intent.key.as_str()
                || durable.is_none_or(|boundary| run.blocks.last().is_none_or(|last| *last > boundary.0)) {
                continue;
            }
            let body = ObjectKey::new(run.object_key(&entry.slug)?)?;
            match self.store.head_drained_search_upload(&body, owner).await? {
                Some(DrainedSearchUpload::Present(object)) if object.size == run.file_size() as u64 => {}
                Some(DrainedSearchUpload::Absent) => {
                    self.store.delete(&intent.key).await?;
                    continue;
                }
                _ => continue,
            }
            run.publication = self.store.retirement_publication(&body).await?.map(Into::into);
            let local = matches!(owner, SearchStagingOwner::Local { .. }) && self.store.local_maintenance_store().is_some();
            if run.publication.is_none() && !local { continue; }
            let trie = TrieKey::l0(BlockIndex(run.blocks[0]))?.to_string();
            let record = SearchRunChange { run: Some(run), retire_only: Some(true), abandon: Some(true), ..Default::default() }.to_artefact()?;
            abandoned.push(ArtefactEntry { trie_key: Some(trie), record: Some(record) });
            if abandoned.len() >= self.config.chunk_size { break; }
        }
        if !abandoned.is_empty() {
            publisher.publish(ArtefactsAdded { storage_version: Some(version.0), storage_epoch: Some(epoch.0),
                table_name: Some(entry.table.schema_and_table()), entries: abandoned, source_msg_id: None }).await?;
        }
        Ok(())
    }

    async fn collect_search_runs(&self, entry: &TableEntry, collection: &rtdb_index::TrieCollection, as_of: Timestamp,
        cut: Option<CatalogCut>, cancellation: &CancellationToken) -> Result<()> {
        let Some((publisher, version, epoch)) = &self.search else { return Ok(()); };
        let mut entries = Vec::new();
        for run in collection.eligible_search_runs(&entry.table, as_of) {
            if cancellation.is_cancelled() { return Err(crate::closed()); }
            let key = ObjectKey::new(run.object_key(&entry.slug)?)?;
            if !self.store.permits_search_release(&key, run.publication.as_ref(), cut).await? { continue; }
            if !self.store.release_search_run(&key, run.publication.as_ref(), cut).await? { continue; }
            let trie_key = TrieKey::l0(rtdb_types::BlockIndex(run.blocks[0]))?.to_string();
            let record = SearchRunChange { run: Some(run.clone()), retire_only: Some(true), ..Default::default() }.to_artefact()?;
            entries.push(ArtefactEntry { trie_key: Some(trie_key), record: Some(record) });
            if entries.len() >= self.config.chunk_size { break; }
        }
        if !entries.is_empty() {
            publisher.remove(ArtefactsRemoved { storage_version: Some(version.0), storage_epoch: Some(epoch.0),
                table_name: Some(entry.table.schema_and_table()), entries, source_msg_id: None }).await?;
        }
        Ok(())
    }

    async fn oldest_search_checkpoint(&self, latest: BlockIndex, cut: CatalogCut) -> Result<Option<(BlockIndex, CatalogCut)>> {
        IoRegion::reading_recovery(self.store.as_ref(), async {
            let directory = ObjectKey::new("blocks")?;
            let oldest = self.store.list(Some(&directory)).await?.into_iter().filter_map(|object| {
                let block = checkpoint_index(direct_child(object.key.as_str(), directory.as_str())?)?;
                (block <= latest).then_some((block, object.key))
            }).min_by_key(|(block, _)| *block);
            let Some((oldest, key)) = oldest else { return Ok(None); };
            let bytes = match self.store.get_fresh(&key).await {
                Ok(bytes) => bytes,
                Err(rtdb_storage::Error::MissingObject(_)) => return Ok(None),
                Err(error) => return Err(error.into()),
            };
            let catalog = BlockCatalog::decode(&bytes)?;
            let Some(through) = catalog.boundary_replica_position() else { return Ok(None); };
            Ok((catalog.block_index() == oldest && through.0 >= 0 && through.epoch() == cut.replica_epoch && through <= cut.through)
                .then_some((oldest, CatalogCut { through, ..cut })))
        }).await
    }

    async fn prune_search_tombstones(&self, entry: &TableEntry, collection: &rtdb_index::TrieCollection, cut: Option<CatalogCut>,
        oldest_checkpoint: &OnceCell<Option<(BlockIndex, CatalogCut)>>, cancellation: &CancellationToken) -> Result<()> {
        let Some((publisher, version, epoch)) = &self.search else { return Ok(()); };
        let Some((cut, latest)) = cut.zip(collection.current().table_catalog().block_index()) else { return Ok(()); };
        let local = self.store.local_maintenance_store().filter(|local| local.defers_trie_releases());
        let mut recovery_gate = None;
        let mut entries = Vec::new();
        for retired in collection.eligible_search_tombstones(&entry.table) {
            if cancellation.is_cancelled() { return Err(crate::closed()); }
            let Some(run) = retired.run.as_ref().filter(|run| run.allocation.is_some()) else { continue; };
            let Some(settled_at) = retired.settled_at_replica_msg_id else { continue; };
            let Some((block, checkpoint)) = *oldest_checkpoint.get_or_try_init(|| self.oldest_search_checkpoint(latest, cut)).await?
                else { continue; };
            if checkpoint.through.0 <= settled_at { continue; }
            if let Some(local) = local && recovery_gate.is_none() {
                let Some(gate) = local.try_lock_recovery_deletion().await? else { break; };
                recovery_gate = Some(gate);
            }
            let first_in_journal = ReplicaPosition::from_epoch_offset(checkpoint.replica_epoch, 0)?;
            let floor = CatalogCut { through: ReplicaPosition(settled_at + 1).max(first_in_journal), ..checkpoint };
            let key = ObjectKey::new(run.object_key(&entry.slug)?)?;
            if !self.store.permits_search_tombstone_prune(&key, run.publication.as_ref(), block, floor).await? { continue; }
            let intent = ObjectKey::new(run.pending_key(&entry.slug)?)?;
            match self.store.head_fresh(&intent).await {
                Err(rtdb_storage::Error::MissingObject(_)) => (),
                Ok(_) => continue,
                Err(error) => return Err(error.into()),
            }
            let trie_key = TrieKey::l0(BlockIndex(run.blocks[0]))?.to_string();
            let record = SearchRunChange { run: Some(run.clone()), retire_only: Some(true),
                prune_settled_at: Some(settled_at), ..Default::default() }.to_artefact()?;
            entries.push(ArtefactEntry { trie_key: Some(trie_key), record: Some(record) });
            if entries.len() >= self.config.chunk_size { break; }
        }
        if !entries.is_empty() {
            let removal = ArtefactsRemoved { storage_version: Some(version.0), storage_epoch: Some(epoch.0),
                table_name: Some(entry.table.schema_and_table()), entries, source_msg_id: None };
            match recovery_gate {
                Some(gate) => publisher.remove_with_recovery_gate(removal, gate).await?,
                None => publisher.remove(removal).await?,
            };
        }
        Ok(())
    }

    async fn collect_table(&self, entry: &TableEntry, keys: &[TrieKey], groups: &BTreeSet<PartGroup>, cut: Option<CatalogCut>, catalog: &TrieCatalog, release: &FileRelease) -> Result<()> {
        let deletes = release.slots.as_ref();
        let cancellation = &release.cancellation;
        if keys.iter().any(|key| key.level() == 0)
            && !(self.store.releases_receipt_l0() && entry.table.stores_expiring_transaction_metadata())
        {
            return Err(crate::invalid("This store cannot release L0 recovery files for the table"));
        }
        let chunk_size = self.config.chunk_size;
        // A shared file belongs in the receipt of the last batch removing members
        // of its group. Keep group releases before releases of their data files.
        let last_group_batch: BTreeMap<_, _> = keys.iter().enumerate()
            .filter_map(|(index, key)| key.part_group().filter(|group| groups.contains(group)).map(|group| (group, index / chunk_size)))
            .collect();
        let mut group_files: BTreeMap<usize, Vec<ObjectKey>> = BTreeMap::new();
        for (group, batch) in last_group_batch {
            if cancellation.is_cancelled() { return Err(crate::closed()); }
            let prefix = ObjectKey::new(entry.slug.group_artefact_prefix(&group))?;
            group_files.entry(batch).or_default().extend(self.store.list(Some(&prefix)).await?.into_iter().map(|file| file.key));
        }
        if !keys.is_empty() {
            let scheduled: BTreeMap<_, _> = keys.iter().enumerate().map(|(index, key)| (key, index / chunk_size)).collect();
            let prefix = ObjectKey::new(entry.slug.packs_prefix())?;
            for object in self.store.list(Some(&prefix)).await? {
                if cancellation.is_cancelled() { return Err(crate::closed()); }
                let Some((ArtefactOwner::Pack(pack), _, _, _)) = entry.slug.parse_artefact_key(object.key.as_str()) else { continue; };
                let held = pack.members().iter().filter(|key| catalog.trie(&entry.table, key).is_some());
                let Some(batches) = held.map(|key| scheduled.get(key).copied()).collect::<Option<Vec<_>>>() else { continue; };
                let batch = batches.into_iter().max().unwrap_or((keys.len() - 1) / chunk_size);
                group_files.entry(batch).or_default().push(object.key);
            }
        }

        let mut batches = Vec::new();
        for (index, chunk) in keys.chunks(chunk_size).enumerate() {
            let trie_files = stream::iter(0..chunk.len()).map(|index| async move {
                let key = &chunk[index];
                let _permit = deletes.acquire().await.map_err(crate::invalid)?;
                if cancellation.is_cancelled() { return Err(crate::closed()); }
                // Listing also catches artefacts whose records have yet to reach this catalog.
                let prefix = ObjectKey::new(entry.slug.artefact_prefix(key))?;
                let mut files: Vec<_> = self.store.list(Some(&prefix)).await?.into_iter().map(|object| object.key).collect();
                files.push(ObjectKey::new(entry.slug.data_key(key))?);
                files.push(ObjectKey::new(entry.slug.metadata_key(key))?);
                Ok::<_, Anomaly>(files)
            }).buffered(self.config.delete_parallelism).collect::<Vec<_>>().await;
            let trie_files = trie_files.into_iter().collect::<Result<Vec<_>>>()?;
            let intent = if let Some(cut) = cut {
                let keys: Vec<_> = group_files.get(&index).into_iter().flatten().chain(trie_files.iter().flatten()).cloned().collect();
                let mut published = BTreeMap::new();
                for key in chunk {
                    let Some(files) = catalog.trie(&entry.table, key).and_then(|trie| trie.published_files.as_ref()) else { continue };
                    if let Some(data) = &files.data { published.insert(ObjectKey::new(entry.slug.data_key(key))?, data); }
                    if let Some(metadata) = &files.metadata { published.insert(ObjectKey::new(entry.slug.metadata_key(key))?, metadata); }
                }
                let files = stream::iter(keys).map(|key| {
                    let version = published.get(&key).copied()
                        .or_else(|| published_artefact(catalog, entry, &key)).cloned();
                    async move {
                        let _permit = deletes.acquire().await.map_err(crate::invalid)?;
                        if cancellation.is_cancelled() { return Err(crate::closed()); }
                        retirement_intent::observe_file(self.store.as_ref(), &key, version).await
                    }
                }).buffered(self.config.delete_parallelism).collect::<Vec<_>>().await;
                let files = files.into_iter().collect::<Result<Vec<_>>>()?;
                Some(PendingRetirement::stage(self.store.as_ref(), cut, &entry.table, chunk, files).await?)
            } else { None };
            batches.push((chunk, trie_files, intent));
        }

        let deferred = self.store.defers_trie_releases();
        if !deferred {
            for key in group_files.values().flatten() {
                if cancellation.is_cancelled() { return Err(crate::closed()); }
                self.store.delete(key).await?;
            }
        }
        for (chunk, trie_files, intent) in batches {
            if cancellation.is_cancelled() { return Err(crate::closed()); }
            if !deferred {
                let results = stream::iter(trie_files).map(|files| async move {
                    let _permit = deletes.acquire().await.map_err(crate::invalid)?;
                    if cancellation.is_cancelled() { return Err(crate::closed()); }
                    let started = std::time::Instant::now();
                    for file in files { self.store.delete(&file).await?; }
                    self.observer.trie_deleted(started.elapsed());
                    Ok::<_, Anomaly>(())
                }).buffer_unordered(self.config.delete_parallelism).collect::<Vec<_>>().await;
                for result in results { result?; }
            }
            if cancellation.is_cancelled() { return Err(crate::closed()); }
            let position = self.publisher.publish(entry.table.clone(), chunk.to_vec()).await?;
            if let Some(intent) = intent { intent.finish(self.store.as_ref(), position, release).await?; }
        }
        Ok(())
    }
}

fn published_artefact<'a>(catalog: &'a TrieCatalog, entry: &TableEntry, key: &ObjectKey) -> Option<&'a PublishedObjectVersion> {
    let (owner, kind, id, version) = entry.slug.parse_artefact_key(key.as_str())?;
    let mut versions = owner.tries().into_iter()
        .filter_map(|key| {
            let record = catalog.trie(&entry.table, &key)?.artefact(&kind, &id, version)?;
            (ArtefactOwner::of(&key, record).ok().as_ref() == Some(&owner)).then_some(record)
        })
        .map(|record| record.published_version.as_ref());
    let first = versions.next().flatten()?;
    versions.all(|version| version == Some(first)).then_some(first)
}

/// The partition groups of tries being collected none of whose members the catalog holds besides them: their artefacts serve no trie once these go.
fn finished_groups(catalog: &TrieCatalog, table: &TableRef, keys: &[TrieKey]) -> BTreeSet<PartGroup> {
    use rtdb_format::keys::BRANCH_FACTOR;

    let collected: BTreeSet<&TrieKey> = keys.iter().collect();
    keys.iter().filter_map(TrieKey::part_group)
        .filter(|group| {
            let members = group.members();
            let held: [Option<bool>; BRANCH_FACTOR as usize] = std::array::from_fn(|bucket| {
                let key = &members[bucket];
                catalog.trie(table, key).map(|_| collected.contains(key))
            });
            crate::retention::all_held_members_scheduled(held)
        })
        .collect()
}

#[async_trait]
impl CycleWorker for TrieCollector {
    async fn collect(&self, cancellation: &CancellationToken) -> Result<()> {
        if cancellation.is_cancelled() { return Err(crate::closed()); }
        let collection = Arc::new(self.partition.trie_collection());
        let as_of = self.garbage_as_of_through(collection.current().table_catalog().block_index()).await?;
        self.collect_cycle(collection, as_of, cancellation).await
    }
}

pub struct BlockCollector {
    store: Arc<dyn ObjectStore>,
    snapshots: Arc<dyn SnapshotSource>,
    observer: Arc<dyn CollectionObserver>,
    config: GarbageConfig,
}

impl BlockCollector {
    pub fn new(store: Arc<dyn ObjectStore>, snapshots: Arc<dyn SnapshotSource>, observer: Arc<dyn CollectionObserver>, config: GarbageConfig) -> Result<Self> {
        config.validate()?;
        Ok(Self { store, snapshots, observer, config })
    }

    async fn sweep(&self, prefix: &str, block_index: fn(&str) -> Option<BlockIndex>, latest: BlockIndex,
        cancellation: &CancellationToken, deletes: &Semaphore,
        on_deleted: fn(&dyn CollectionObserver, Duration)) -> Result<()> {
        if cancellation.is_cancelled() { return Err(crate::closed()); }
        let prefix = ObjectKey::new(prefix).map_err(crate::invalid)?;
        let objects = self.store.list(Some(&prefix)).await.map_err(crate::invalid)?;
        let objects = objects.into_iter().filter(|object| {
            direct_child(object.key.as_str(), prefix.as_str()).and_then(block_index)
                .is_some_and(|index| block_is_garbage(index, latest, self.config.blocks_to_keep))
        });
        let results = stream::iter(objects).map(|object| async move {
            let _permit = deletes.acquire().await.map_err(crate::invalid)?;
            if cancellation.is_cancelled() { return Err(crate::closed()); }
            let started = std::time::Instant::now();
            self.store.collect_recovery_file(&object.key).await?;
            on_deleted(self.observer.as_ref(), started.elapsed());
            Ok(())
        }).buffer_unordered(self.config.delete_parallelism).collect::<Vec<Result<()>>>().await;
        for result in results { result?; }
        Ok(())
    }
}

#[async_trait]
impl CycleWorker for BlockCollector {
    async fn collect(&self, cancellation: &CancellationToken) -> Result<()> {
        if cancellation.is_cancelled() { return Err(crate::closed()); }
        let snapshot = self.snapshots.snapshot();
        let Some(latest) = snapshot.table_catalog().block_index() else { return Ok(()); };
        // A local unlink needs the root's exclusive recovery gate, so serialize this cycle's attempts at it.
        let parallelism = if self.store.local_maintenance_store().is_some() { 1 } else { self.config.delete_parallelism };
        let deletes = Arc::new(Semaphore::new(parallelism));
        if let Err(error) = self.sweep("blocks", checkpoint_index, latest, cancellation, &deletes, |observer, elapsed| observer.block_file_deleted(elapsed)).await {
            if cancellation.is_cancelled() { return Err(crate::closed()); }
            self.observer.table_failed(None, &error);
        }
        if self.store.queues_offloaded_payload_reclamation()
            && let Err(error) = self.sweep("oversized", oversized_block_index, latest, cancellation, &deletes, |observer, elapsed| observer.offloaded_payload_deleted(elapsed)).await
        {
            if cancellation.is_cancelled() { return Err(crate::closed()); }
            self.observer.table_failed(None, &error);
        }
        let entries: Vec<_> = snapshot.table_catalog().entries().cloned().collect();
        stream::iter(entries).map(|entry| {
            let deletes = Arc::clone(&deletes);
            async move {
            if let Err(error) = self.sweep(&format!("{}/blocks", entry.slug.table_prefix()), checkpoint_index, latest, cancellation, &deletes, |observer, elapsed| observer.table_block_file_deleted(elapsed)).await
                    && !cancellation.is_cancelled() {
                    self.observer.table_failed(Some(&entry.table), &error);
                }
            }
        }).buffer_unordered(self.config.table_parallelism).for_each(|_| async {}).await;
        if cancellation.is_cancelled() { Err(crate::closed()) } else { Ok(()) }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        ops::RangeInclusive,
        sync::atomic::{AtomicBool, AtomicU64, Ordering},
    };

    use bytes::Bytes;
    use chrono::TimeDelta;
    use rtdb_storage::reclaim::kernel::{
        EdgeSet, Incarnation, SourcePosition, SourceWatermarks, Src,
    };
    use rtdb_storage::{
        MemoryStore,
        reclaim::{allocate::AllocationWriter, ledger::Ledger},
        sealing::cipher::Cipher,
    };

    use super::*;

    struct TestHistory {
        publication: tokio::sync::Mutex<()>,
        epoch: AtomicU64,
        applied: AtomicU64,
        available: AtomicBool,
        mirrored: std::sync::Mutex<BTreeSet<Name>>,
        source_heads: BTreeMap<Src, SourcePosition>,
    }

    struct TestHead<'a> {
        history: &'a TestHistory,
        _lock: tokio::sync::MutexGuard<'a, ()>,
    }

    impl SourceWatermarks for TestHistory {
        fn intake_at(&self, _: &Src, _: Position) -> Option<SourcePosition> {
            None
        }
    }

    impl Edges for TestHistory {
        fn catalog(&self, _: RangeInclusive<Position>) -> EdgeSet {
            EdgeSet::Known(Vec::new())
        }
        fn replica(&self, _: RangeInclusive<Position>) -> EdgeSet {
            EdgeSet::Known(Vec::new())
        }
        fn source(&self, _: &Src, _: RangeInclusive<SourcePosition>) -> EdgeSet {
            EdgeSet::Known(Vec::new())
        }
        fn source_heads(&self) -> Option<&BTreeMap<Src, SourcePosition>> {
            Some(&self.source_heads)
        }
    }

    #[async_trait]
    impl ReclamationHistory for TestHistory {
        async fn lock_head(&self) -> Result<Box<dyn ReclamationHead + '_>> {
            Ok(Box::new(TestHead {
                history: self,
                _lock: self.publication.lock().await,
            }))
        }
    }

    #[async_trait]
    impl ReclamationHead for TestHead<'_> {
        fn epoch(&self) -> Epoch {
            self.history.epoch.load(Ordering::Acquire)
        }
        fn position(&self) -> Position {
            self.history.applied.load(Ordering::Acquire)
        }
        fn edges(&self) -> &(dyn Edges + Sync) {
            self.history
        }

        async fn ensure_mirrored(&mut self, grants: &[CommittedGrant]) -> Result<()> {
            if !self.history.available.load(Ordering::Acquire) {
                return Err(crate::closed());
            }
            self.history
                .mirrored
                .lock()
                .unwrap()
                .extend(grants.iter().map(|grant| grant.grant().name().clone()));
            Ok(())
        }
    }

    #[tokio::test]
    async fn gc_resumes_a_committed_grant_after_mirror_failure_and_rechecks_late_uploads() {
        let history = Arc::new(TestHistory {
            publication: tokio::sync::Mutex::new(()),
            epoch: AtomicU64::new(1),
            applied: AtomicU64::new(1),
            available: AtomicBool::new(false),
            mirrored: std::sync::Mutex::new(BTreeSet::new()),
            source_heads: BTreeMap::new(),
        });
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let ledger = Arc::new(ReclamationLedger::new(
            Ledger::memory(),
            Incarnation([1; 32]),
            Arc::new(Cipher::new(&[1; 32]).unwrap()),
        ));
        ledger.initialize(1, Bytes::new()).await.unwrap();
        assert!(matches!(
            ledger
                .read()
                .await
                .unwrap()
                .advance_head(1, 1, history.as_ref())
                .await
                .unwrap(),
            CasOutcome::Committed { .. }
        ));
        let writer = AllocationWriter::new(Arc::clone(&ledger), Arc::clone(&store));
        let body = Bytes::from_static(b"same bytes");
        let retired = writer
            .put_at(1, history.as_ref(), &[], body.clone())
            .await
            .unwrap();
        let retained = writer
            .put_at(1, history.as_ref(), &[], body.clone())
            .await
            .unwrap();
        writer.release(&retired).await.unwrap();

        let retired = ObjectCoordinate::Default(retired.name);
        let retained = ObjectCoordinate::Default(retained.name);
        let retired_key = retired.key().unwrap();
        let retained_key = retained.key().unwrap();
        let collector =
            ReclamationCollector::new(history.clone(), Arc::clone(&ledger), Arc::clone(&store));
        let cancellation = CancellationToken::new();
        assert!(collector.collect(&cancellation).await.is_err());
        let pending = ledger.read().await.unwrap();
        assert_eq!(
            pending
                .pending_grants()
                .map(|grant| grant.grant().name().clone())
                .collect::<Vec<_>>(),
            [retired.name()]
        );
        assert_eq!(store.get(&retired_key).await.unwrap(), body);

        ledger.install(2).await.unwrap();
        history.epoch.store(2, Ordering::Release);
        history.available.store(true, Ordering::Release);
        collector.collect(&cancellation).await.unwrap();
        assert_eq!(
            *history.mirrored.lock().unwrap(),
            BTreeSet::from([retired.name()])
        );
        assert!(
            ledger
                .read()
                .await
                .unwrap()
                .state()
                .is_settled(&retired.name())
        );
        assert!(matches!(
            store.get(&retired_key).await,
            Err(rtdb_storage::Error::MissingObject(_))
        ));

        store.put(&retired_key, body.clone()).await.unwrap();
        collector.sweep_orphans(&cancellation).await.unwrap();
        assert!(matches!(
            store.get(&retired_key).await,
            Err(rtdb_storage::Error::MissingObject(_))
        ));
        assert_eq!(store.get(&retained_key).await.unwrap(), body);
    }

    /// As XTDB subtracts a signed `java.time.Duration`, a negative lifetime moves the threshold later, never errors.
    #[test]
    fn lifetime_micros_accepts_negative_lifetimes_and_rounds_up() {
        assert_eq!(lifetime_micros(TimeDelta::hours(24)), Some(86_400_000_000));
        assert_eq!(lifetime_micros(TimeDelta::zero()), Some(0));
        assert_eq!(lifetime_micros(TimeDelta::nanoseconds(1)), Some(1));
        assert_eq!(lifetime_micros(TimeDelta::hours(-1)), Some(-3_600_000_000));
        assert_eq!(lifetime_micros(TimeDelta::nanoseconds(-1)), Some(0));
        assert_eq!(lifetime_micros(TimeDelta::nanoseconds(-1_001)), Some(-1));
        assert_eq!(lifetime_micros(TimeDelta::MAX), None);
    }
}
