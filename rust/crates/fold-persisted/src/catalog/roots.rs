//! Catalog roots, fork caps and the batch times a catalog serves.

use rtdb_unit_store::unit_store::UnitStore;
use std::sync::Arc;

use crate::catalog::{BoundedCatalog, CatalogEvent, root_name};
use crate::head::HeadState;
use crate::HeadExtension;
use crate::live::LiveIndex;
use rtdb_value::coord::TimedCut as Cut;
use crate::history::{BirthRoot, DbHead};
use crate::durable_roots::retained::{RegisteredForkBirth, RegisteredRetainedRoot};
use rtdb_unit_store::cache::BufferPool;
use rtdb_format::trie::TrieConfig;
use {
    rtdb_value::{error::{Anomaly, AnomalyCategory, Kind, Result, UnsupportedKind}, timestamp::Timestamp, coord::{Lsn, Version, Cut as Basis}, position::{TransactionKey, TxId}},
    rtdb_value::object::ObjectRef, crate::catalog::publish::{ForkEdge, RootPublish},
};
use uuid::Uuid;

use crate::catalog::{PageCache, Successors, database_id};
use rtdb_seal::layout::FIXED;
use rtdb_unit_store::unit_name::UnitName;

/// Where replay reads the catalog root it opens from.
#[derive(Clone)]
pub struct Catalogs {
    pub store: Arc<UnitStore>,
    pub head_extension: &'static dyn HeadExtension,
    pub cache: Arc<PageCache>,
    /// The budget the transaction state's decisions charge.
    pub memory: Arc<rtdb_budget::memory::MemoryBudget>,
    /// The caps on the fold metadata's maps, which an installed root does not carry.
    pub fold_meta_limits: crate::meta::HeadLimits,
    /// The key of the database's lineage, which every head it opens derives iids under.
    pub lineage_keys: rtdb_keys::lineage::LineageKeys,
    /// The successors each head of the database reads its files through.
    pub successors: Arc<dyn FollowedSuccessors>,
    pub batch_times: Arc<dyn ForkBatchTime>,
    pub monotonic: Arc<dyn rtdb_effects::Monotonic>,
}

impl Catalogs {
    pub fn head_codec(&self) -> &'static dyn HeadExtension {
        self.head_extension
    }

    pub fn schemas(&self) -> Result<rtdb_history::admission::SchemaInventory> {
        self.head_codec().inventory()
    }

    fn open_image(&self, catalog: &BoundedCatalog) -> Result<Option<DbHead>> {
        catalog.head_image_with(Some(self.head_codec()), &self.schemas()?)
    }

    pub fn checkpoint(&self, catalog: &BoundedCatalog, head: &DbHead) -> Result<BoundedCatalog> {
        let extension = self.head_codec();
        let inventory = extension.inventory()?;
        catalog.with_head_image_with(head, Some((extension, &inventory)))
    }


    /// `head` reading its files through the successors its database follows.
    pub fn following(&self, head: HeadState) -> HeadState {
        let successors = self.successors.of(&head.meta);
        head.following(successors)
    }
}

/// The successors a database's head follows, as of its fold metadata: those scoped to it and to its ancestors.
/// The erasure band records successors; a head only reads through them.
pub trait FollowedSuccessors: Send + Sync {
    fn of(&self, meta: &DbHead) -> Arc<dyn Successors>;
}

/// Resolves a requested fork time against the opened parent's retained batches.
#[async_trait::async_trait]
pub trait ForkBatchTime: Send + Sync {
    async fn version_at(&self, head: &HeadState, storage: &Arc<BufferPool>, time: Timestamp) -> Result<Version>;
}

/// A fork's basis, pinned by content: the catalog root published at `root_lsn` and its top-page digest, read as of the
/// parent's system time `cap` when the fork is at a cut below the root.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ForkPin {
    pub root_lsn: Lsn,
    pub root: [u8; 32],
    pub cap: Option<Timestamp>,
    pub exact: Option<(Version, Timestamp)>,
}

/// The head of a database no flush has published yet.
pub fn empty(database: Uuid, catalogs: &Catalogs) -> HeadState {
    catalogs.following(HeadState::empty(database_id(database), DbHead::genesis(*database.as_bytes()).with_limits(catalogs.fold_meta_limits),
        &catalogs.store, Arc::clone(&catalogs.cache), TrieConfig::default(), catalogs.lineage_keys.clone()))
}

/// A published root that cannot be installed: the caller quarantines the database id. A root whose admitted schema
/// this node cannot read is not this refusal but `UnsupportedKind::BehindSchema`, which redirects the database to a node
/// that reads it.
fn install_refused(detail: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::INSTALL_REFUSED, format!("The published root cannot be installed: {detail}"))
}

/// The inventory used by the existing mixed-format openings.
pub fn host_inventory() -> rtdb_history::admission::SchemaInventory {
    let mut inventory = base_inventory();
    register_placed_schemas(&mut inventory).expect("unique schema family");
    inventory
}

/// Admits the placed families in a birth already judged to carry placed state.
pub fn admit_placed_birth(head: &DbHead) -> Result<DbHead> {
    let mut placed = rtdb_history::admission::SchemaInventory::default();
    register_placed_schemas(&mut placed)?;
    let inventory = host_inventory();
    match head.admitted_schemas().lazy_admissions_for(&inventory, |family| {
        family == <rtdb_format::log_record::Record as rtdb_value::schema::Schema>::NAME
            || placed.lazy_write_schemas().any(|(name, _)| family == name)
    })? {
        Some(admission) => head.admit_schemas(admission, &inventory),
        None => Ok(head.clone()),
    }
}

pub(crate) fn base_inventory() -> rtdb_history::admission::SchemaInventory {
    let mut inventory = rtdb_history::admission::SchemaInventory::default();
    inventory.add_lazy::<crate::history::ReservationSnapshot>().expect("unique schema family");
    inventory.add_lazy::<rtdb_format::log_record::reservation::ReservationRecord>().expect("unique schema family");
    inventory.add_lazy::<rtdb_format::log_record::Record>().expect("unique schema family");
    inventory.add::<rtdb_history::Entry>().expect("unique schema family");
    inventory.add::<rtdb_history::admission::SchemaAdmitted>().expect("unique schema family");
    inventory.add::<rtdb_history::lineage::Birth>().expect("unique schema family");
    inventory.add::<rtdb_history::lineage::ForkCatalog>().expect("unique schema family");
    inventory.add::<rtdb_history::lineage::ForkFilterOpening>().expect("unique schema family");
    inventory.add::<rtdb_history::lineage::ForkPinned>().expect("unique schema family");
    inventory.add::<rtdb_history::lineage::ForkReleased>().expect("unique schema family");
    inventory.add::<rtdb_history::lineage::ForkMaterialized>().expect("unique schema family");
    inventory.add::<rtdb_history::lineage::Restored>().expect("unique schema family");
    inventory.add::<crate::sections::HistoryPin>().expect("unique schema family");
    inventory.add::<crate::sections::HistoryPinReleased>().expect("unique schema family");
    inventory.add::<crate::sections::HistoryWindow>().expect("unique schema family");
    inventory.add::<crate::sections::HistoryFloorRaised>().expect("unique schema family");
    inventory.add::<crate::sections::Punctured>().expect("unique schema family");
    inventory.add::<crate::sections::LineageMask>().expect("unique schema family");
    inventory.add::<crate::sections::TextEraseCorrections>().expect("unique schema family");
    inventory.add::<crate::sections::TextWriteUpdates>().expect("unique schema family");
    inventory.add::<crate::sections::RowAddresses>().expect("unique schema family");
    inventory.add::<crate::history::RowAddressHistory>().expect("unique schema family");
    inventory.add::<crate::history::GroupedExpiryCarries>().expect("unique schema family");
    inventory.add::<crate::sections::CensusRegisterEdit>().expect("unique schema family");
    inventory.add::<crate::sections::CensusSnapshot>().expect("unique schema family");
    inventory.add::<crate::census::CensusHostRegister>().expect("unique schema family");
    inventory.add::<crate::sections::CatalogPublish>().expect("unique schema family");
    inventory.add::<crate::sections::RootPublish>().expect("unique schema family");
    inventory.add::<crate::sections::Removed>().expect("unique schema family");
    inventory.add::<crate::sections::FlushCut>().expect("unique schema family");
    inventory.add::<crate::sections::SketchesDropped>().expect("unique schema family");
    inventory.add::<crate::sections::TxBatch>().expect("unique schema family");
    inventory.add::<crate::history::TableDefinitions>().expect("unique schema family");
    inventory.add::<crate::history::ScopedHoldEdit>().expect("unique schema family");
    inventory.add::<crate::history::StagingRootEdit>().expect("unique schema family");
    inventory.add_lazy::<crate::history::GlobalGenerations>().expect("unique schema family");
    inventory.add_lazy::<crate::history::SetGlobals>().expect("unique schema family");
    inventory.add_lazy::<crate::history::OwnerCounterEdit>().expect("unique schema family");
    inventory.add_lazy::<crate::history::OwnerCounterSnapshot>().expect("unique schema family");
    inventory.add_lazy::<crate::history::custody_edep::EdepHeadRestore>().expect("unique schema family");
    inventory.add_lazy::<crate::history::custody_edep::CustodyEdep>().expect("unique schema family");
    inventory.add_lazy::<crate::history::custody_edep::CustodyEdepHistory>().expect("unique schema family");
    inventory.add::<crate::history::GenerationFloorSection>().expect("unique schema family");
    inventory.add_lazy::<crate::history::PrincipalRevocationCheckpoint>().expect("unique schema family");
    inventory.add_lazy::<crate::history::FenceFloors>().expect("unique schema family");
    inventory.add_lazy::<crate::history::FenceEdits>().expect("unique schema family");
    inventory.add::<crate::history::TextSamplePublished>().expect("unique schema family");
    inventory.add::<crate::history::StagingRoot>().expect("unique schema family");
    inventory.add::<crate::history::HeadCut>().expect("unique schema family");
    inventory.add::<crate::history::HeadWitness>().expect("unique schema family");
    inventory.add::<crate::history::Lineage>().expect("unique schema family");
    inventory.add::<crate::history::Definitions>().expect("unique schema family");
    inventory.add::<crate::history::Retention>().expect("unique schema family");
    inventory.add::<crate::history::Erasure>().expect("unique schema family");
    inventory.add::<crate::history::TextEpochs>().expect("unique schema family");
    inventory.add::<crate::history::CatalogHead>().expect("unique schema family");
    inventory.add::<crate::census::LiveRows>().expect("unique schema family");
    inventory
}

#[doc(hidden)]
pub fn register_placed_schemas(inventory: &mut rtdb_history::admission::SchemaInventory) -> Result<()> {
    // R60 RE5(a): logged only by the owners of a placed database, so admitted with the placement map's, never by an open.
    inventory.add_lazy::<crate::history::PurgeLogged>()?;
    inventory.add_lazy::<crate::history::PurgeFrontiers>()?;
    // R60 P1 K-a: logged only by the home of a placed database, so admitted with the placement map's, never by an open.
    inventory.add_lazy::<crate::history::CarriesFolded>()?;
    // SHARD-v2 R60 P1 K2: written only by an owner that carried a kept count, so admitted with the placement map's.
    inventory.add_lazy::<crate::history::VersionedCarries>()?;
    // The SHARD-v1 placement register's snapshot: read by every build, admitted only at a database's first shard.
    inventory.add_lazy::<crate::history::PlacementSnapshot>()?;
    inventory.add_lazy::<crate::history::PlacementTrailSnapshot>()?;
    inventory.add_lazy::<crate::history::AnchorAttempts>()?;
    // Why a restore of a database of shards happened (SHARD-v2 R60 S7): read by every build, admitted only where home writes it,
    // so a database of one shard never admits it and keeps its bytes.
    inventory.add_lazy::<rtdb_history::lineage::RestoreCause>()?;
    Ok(())
}

/// The head opened from a published root: the catalog and fold metadata `HeadState::install` restores, the state after the
/// record at `through`, with an empty live index above it.
/// Every failure but unavailable storage and an unreadable schema is refused `INSTALL_REFUSED`.
pub async fn open(root: ObjectRef, root_publish: &RootPublish, catalogs: &Catalogs) -> Result<HeadState> {
    let refused = |detail: &dyn std::fmt::Display| install_refused(detail);
    let tx_id = i64::try_from(root_publish.frontier.0).map(TxId)
        .map_err(|_| refused(&"a published position exceeds the transaction id range"))?;
    let flushed = TransactionKey { tx_id, system_time: root_publish.t_through };
    let head = HeadState::install_with(root, &catalogs.store, Arc::clone(&catalogs.cache),
        LiveIndex::new(Some(flushed), TrieConfig::default()), catalogs.lineage_keys.clone(),
        |catalog| catalogs.open_image(catalog)).await
        .map_err(|error| match error.category() {
            // Unavailable storage refuses nothing deterministically: the caller retries the install.
            AnomalyCategory::Unavailable | AnomalyCategory::Busy => error,
            // The image's head admits a schema this build cannot read ([`DbHead::restore`] checks it first).
            _ if error.is(&Kind::Unsupported(UnsupportedKind::BehindSchema)) => error,
            _ => refused(&error),
        })?
        .with_limits(catalogs.fold_meta_limits);
    if head.catalog().top_digest().map_err(|error| refused(&error))? != root_publish.root
        || head.catalog().fold_digest().map_err(|error| refused(&error))? != root_publish.fold
    {
        return Err(refused(&"the installed catalog does not match its publication"));
    }
    if !root_publish.covers_version(head.meta.head().basis.version()) {
        return Err(refused(&"the installed fold metadata runs past the position its root covers"));
    }
    Ok(catalogs.following(head))
}

/// A fork child's head: a registered parent root, read in place, checked against the pinned digest, and
/// re-incarnated so the child's cuts name new pages under its own database id while unchanged pages keep the parent's.
/// The child's fold metadata is `DbHead::fork_child_at_root` of the parent's at the pinned root, as of the parent's last batch
/// at or before `pin.cap` when the fork is capped, with the parent cut as its lineage.
/// A cap below the root's history floor is refused `basis-retired`: the root's files no longer hold every version there.
/// Its history floor is the parent's once the pinned root's `RootPublish` is folded.
pub async fn open_fork(
    database: Uuid, registered: RegisteredRetainedRoot, cap: Option<Timestamp>, exact: Option<(Version, Timestamp)>,
    birth_time: Timestamp, catalogs: &Catalogs,
) -> Result<HeadState> {
    let (through, root) = registered.identity();
    let pin = ForkPin { root_lsn: through, root, cap, exact };
    open_inherited_catalog(database, registered.database(), pin, birth_time, catalogs).await
}

async fn open_inherited_catalog(database: Uuid, parent: Uuid, pin: ForkPin, birth_time: Timestamp, catalogs: &Catalogs) -> Result<HeadState> {
    let refused = |detail: &dyn std::fmt::Display| install_refused(detail);
    let name = root_name(database_id(parent), pin.root_lsn);
    let catalog = BoundedCatalog::install(ObjectRef { name, digest: pin.root }, catalogs.store.clone(), catalogs.lineage_keys.object_names().clone(), Arc::clone(&catalogs.cache)).await
        .map_err(|error| match error.category() {
            AnomalyCategory::Unavailable | AnomalyCategory::Busy => error,
            _ => refused(&error),
        })?;
    if catalog.top_digest().map_err(|error| refused(&error))? != pin.root {
        return Err(refused(&"the parent's root does not match the digest the fork pinned"));
    }
    let parent_meta = catalogs.open_image(&catalog)?.ok_or_else(|| refused(&"the parent's root records no head"))?;
    let catalog = catalog.with_successors(catalogs.successors.of(&parent_meta));
    let cut = match (pin.exact, pin.cap) {
        (Some((version, time)), _) => {
            if time < catalog.fold().read_floor() {
                return Err(Anomaly::from_code(crate::errors::BASIS_RETIRED, "The fork's exact cut is below the parent's history floor"));
            }
            Some(Cut { basis: Basis::new(*parent.as_bytes(), version.0), system_time: time })
        }
        (None, Some(time)) => Some(capped_cut(&catalog, &parent_meta, *parent.as_bytes(), pin.root_lsn, time, catalogs).await?),
        (None, None) => None,
    };
    let catalog = catalog.reincarnate(database_id(database), Version(pin.root_lsn.0))
        .with_published(parent_meta.head().system_time, parent_meta.retention().readable_window(), None);
    let tx_id = i64::try_from(pin.root_lsn.0).map(TxId).map_err(|_| refused(&"the fork position exceeds the transaction id range"))?;
    let edge = ForkEdge { predecessor: database_id(parent), through: pin.root_lsn, evidence: pin.root };
    let parent_head = parent_meta.head();
    let root = if cut.is_some_and(|cut| cut.basis.version() > parent_head.basis.version() || cut.system_time > parent_head.system_time) {
        // A root may cover control frames above the last batch recorded in
        // its data fold. Only its registered publication can extend that bound.
        let registered = RegisteredRetainedRoot::require(
            catalogs.store.as_ref(), parent, logkeeper_contract::Lsn(pin.root_lsn.0), pin.root,
        ).await?;
        let (_, image) = registered.image(catalogs.store.as_ref()).await?;
        BirthRoot { version: image.root_publish.frontier, time: image.root_publish.t_through }
    } else {
        BirthRoot { version: parent_head.basis.version(), time: parent_head.system_time }
    };
    let mut meta = DbHead::fork_child_at_root(&parent_meta, *parent.as_bytes(), *database.as_bytes(), pin.root_lsn, root, cut, edge, catalogs.fold_meta_limits)
        .and_then(|child| catalogs.head_codec().inherit_birth_anchors(&parent_meta, child))
        .map_err(|error| refused(&error))?;
    let system_time = meta.head().system_time;
    meta.census_fold_mut().start_moments(birth_time);
    let head = HeadState::from_parts(catalog, Arc::new(meta), LiveIndex::new(Some(TransactionKey { tx_id, system_time }), TrieConfig::default()),
        catalogs.lineage_keys.clone())?;
    Ok(catalogs.following(head))
}

pub async fn open_fork_birth(registered: &RegisteredForkBirth, catalogs: &Catalogs) -> Result<HeadState> {
    let database = registered.database();
    let fork = registered.fork();
    if fork.filtered.is_none() && fork.shared.is_none() {
        return open_inherited_catalog(database, fork.parent, ForkPin { root_lsn: Lsn(fork.at), root: fork.root, cap: None, exact: None }, fork.birth_time, catalogs).await;
    }
    open_projected_birth(database, fork, catalogs).await
}

async fn open_projected_birth(database: Uuid, fork: &crate::durable_roots::ForkRoot, catalogs: &Catalogs) -> Result<HeadState> {
    let refused = |detail: &str| install_refused(detail);
    let tx_id = i64::try_from(fork.at).map(TxId).map_err(|_| refused("the fork position exceeds the transaction id range"))?;
    let owner = fork.catalog_owner();
    let mut catalog = BoundedCatalog::install(
        fork.catalog_root(), catalogs.store.clone(), catalogs.lineage_keys.object_names().clone(), Arc::clone(&catalogs.cache),
    ).await?;
    let mut meta = catalogs.open_image(&catalog)?.ok_or_else(|| refused("the fork root records no head"))?;
    let edge = ForkEdge { predecessor: database_id(fork.parent), through: Lsn(fork.at), evidence: fork.root };
    let depth = if fork.filtered.is_some() { 0 } else { fork.depth };
    if meta.lineage().birth_edge() != Some(edge) || meta.lineage().fork_depth() != depth
        || meta.head().basis != Basis::new(*owner.as_bytes(), fork.at)
        || catalog.at() != Version(fork.at)
    {
        return Err(refused("the catalog does not match the fork it belongs to"));
    }
    let inherited = meta.inherited_birth_version();
    if let crate::durable_roots::ForkCut::Exact { position, .. } = fork.cut
        && inherited != Some(Version(position))
    {
        return Err(refused("the catalog does not record the fork's exact inherited version"));
    }
    if let Some(image) = &fork.filtered
        && (inherited != Some(Version(image.position)) || meta.filtered_birth_census().is_none_or(|birth| {
            birth.position != image.position || birth.time != image.time
                || birth.aggregate.register() != meta.census_register()
        }))
    {
        return Err(refused("the filtered root has no census for its birth cut and register"));
    }
    if let Some(image) = &fork.shared && meta.census_fold().time() != image.time {
        return Err(refused("the shared root has no census at its cap"));
    }
    if owner != database {
        if !matches!(fork.cut, crate::durable_roots::ForkCut::DeclaredLoss { .. }) {
            return Err(refused("the catalog belongs to another database"));
        }
        meta = meta.rebase_fork_birth(*database.as_bytes())?;
        meta.census_fold_mut().start_moments(fork.birth_time);
        if let Some(mut birth) = meta.filtered_birth_census().cloned() {
            birth.aggregate = meta.census_fold().aggregate().clone();
            meta = meta.with_filtered_birth_census(birth);
        }
        catalog = catalog.reincarnate(database_id(database), Version(fork.at));
    } else if meta.census_fold().moment_time() != fork.birth_time {
        return Err(refused("the fork root's census moment time does not match its birth time"));
    }
    let live = LiveIndex::new(Some(TransactionKey { tx_id, system_time: meta.head().system_time }), TrieConfig::default());
    let head = HeadState::from_parts(catalog, Arc::new(meta.with_limits(catalogs.fold_meta_limits)), live, catalogs.lineage_keys.clone())?;
    Ok(catalogs.following(head))
}

/// The buffer pool a capped fork's open reads the parent root's batch times through.
const BATCH_LOOKUP_POOL_BYTES: usize = 16 << 20;

/// The parent's cut a fork capped at `time` reads its root as of: the last batch at or before `time`.
async fn capped_cut(
    catalog: &BoundedCatalog, parent_meta: &DbHead, parent: [u8; 16], root_lsn: Lsn, time: Timestamp, catalogs: &Catalogs,
) -> Result<Cut> {
    if time < catalog.fold().read_floor() {
        return Err(Anomaly::from_code(crate::errors::BASIS_RETIRED, "The fork's cap is below the parent's history floor"));
    }
    let tx_id = i64::try_from(root_lsn.0).map(TxId).map_err(|_| Anomaly::from_code(crate::errors::FORK_POSITION, "The fork position exceeds the transaction id range"))?;
    let head = HeadState::from_parts(catalog.clone(), Arc::new(parent_meta.clone()),
        LiveIndex::new(Some(TransactionKey { tx_id, system_time: parent_meta.head().system_time }), TrieConfig::default()),
        catalogs.lineage_keys.clone())?;
    let storage = Arc::new(BufferPool::new(Arc::clone(&catalogs.store), BATCH_LOOKUP_POOL_BYTES, Arc::clone(&catalogs.monotonic)));
    let version = catalogs.batch_times.version_at(&head, &storage, time).await?;
    let position = parent_meta.surviving_position_at(version.0, time);
    parent_meta.check_not_undone(position)?;
    Ok(Cut { basis: Basis::new(parent, position), system_time: time })
}



/// The root an `RootPublish` names: the top page named for its cut `through`.
pub fn root(database: Uuid, root_publish: &RootPublish) -> ObjectRef {
    ObjectRef { name: root_name(database_id(database), root_publish.through), digest: root_publish.root }
}

/// The catalog event an entry's sections fold, if any.
pub fn catalog_event(sections: &rtdb_history::Entry) -> Result<Option<CatalogEvent>> {
    if let Some(publish) = sections.decode_section::<crate::sections::CatalogPublish>()? {
        return Ok(Some(CatalogEvent::Publish(publish.0)));
    }
    if let Some(removed) = sections.decode_section::<crate::sections::Removed>()? {
        return Ok(Some(CatalogEvent::Removed(removed.names)));
    }
    if let Some(dropped) = sections.decode_section::<crate::sections::SketchesDropped>()? {
        return Ok(Some(CatalogEvent::DropSketches(dropped.tables)));
    }
    Ok(None)
}

/// Writes the catalog pages named since `since`, its sketch pages first, ending with the top page named for the cut
/// `through`, and returns the root an `RootPublish` with that `through` names with the image it is the root of: `catalog`
/// holding each sketch page by the digest storing it gave, which is what the root commits to.
pub async fn write_root(
    catalog: &BoundedCatalog,
    since: &BoundedCatalog,
    through: rtdb_value::coord::Lsn,
    store: &Arc<UnitStore>,
) -> Result<(ObjectRef, BoundedCatalog)> {
    let sealed = catalog.with_sealed_sketches(store.as_ref()).await?;
    let delta = sealed.write_delta(since, through)?;
    for (key, bytes) in delta.objects()? {
        store.put_unit(&UnitName::new(key)?, &FIXED, bytes).await?;
    }
    let root = delta
        .root()
        .ok_or_else(|| Anomaly::from_code(crate::errors::INVALID_FLUSH, "A catalog delta always ends with its top page"))?;
    Ok((root, sealed))
}

#[cfg(test)]
mod tests {
    use crate::catalog::PageCache;
    use rtdb_value::coord::TimedCut as Cut;
    use crate::meta::{BranchTable, HeadLimits};
    use {rtdb_budget::memory::MemoryBudget, rtdb_value::{id::TableRef, timestamp::Timestamp, coord::Cut as Basis}};

    use super::*;

    #[test]
    fn host_inventory_registers_the_build_schema_families() {
        use rtdb_value::schema::Schema;
        let inventory = host_inventory();
        assert!(inventory.reads(rtdb_history::Entry::NAME, rtdb_history::Entry::ID));
        assert!(inventory.reads(rtdb_history::admission::SchemaAdmitted::NAME, rtdb_history::admission::SchemaAdmitted::ID));
        assert!(inventory.reads(rtdb_history::lineage::Birth::NAME, rtdb_history::lineage::Birth::ID));
        assert!(inventory.reads(rtdb_history::lineage::RestoreCause::NAME, rtdb_history::lineage::RestoreCause::ID));
        assert!(inventory.lazy_write_schemas().any(|(family, _)| family == rtdb_history::lineage::RestoreCause::NAME),
            "SHARD-v2 R60 S7: the restore cause is admitted only where a database of shards writes it");
    }

    #[test]
    fn retired_founder_revision_schema_is_refused() {
        use rtdb_history::admission::{AdmittedSchemas, SchemaAdmitted};
        use rtdb_value::schema::SchemaId;

        let family = "rtdb.fold.FounderRevisionFloor";
        let inventory = host_inventory();
        assert!(inventory.write_schemas().chain(inventory.lazy_write_schemas()).all(|(name, _)| name != family));
        let admission = SchemaAdmitted::from_single(family, SchemaId([1; 32]));
        let error = AdmittedSchemas::default().apply(admission, &inventory).unwrap_err();
        assert!(error.is(&Kind::Unsupported(UnsupportedKind::BehindSchema)));
    }

    #[test]
    fn catalog_io_uses_only_the_installed_head_codec() -> Result<()> {
        let catalogs = catalogs();
        let database = Uuid::from_u128(42);
        let head = empty(database, &catalogs);
        let base = catalogs.checkpoint(head.catalog(), &head.meta)?;
        let mixed = head.catalog().with_head_image(&head.meta)?;
        assert_eq!(base.top_digest()?, mixed.top_digest()?);

        let placed = admit_placed_birth(&head.meta)?;
        let kind = Kind::Unsupported(UnsupportedKind::BehindSchema);
        assert!(catalogs.checkpoint(head.catalog(), &placed).err().unwrap().is(&kind));
        let image = head.catalog().with_head_image(&placed)?;
        assert!(catalogs.open_image(&image).err().unwrap().is(&kind));
        Ok(())
    }

    #[test]
    fn catalog_open_uses_the_installed_extension_only_after_placed_admission() -> Result<()> {
        use rtdb_history::{Entry, admission::SchemaInventory};

        struct SelectedHead;
        impl HeadExtension for SelectedHead {
            fn register_schemas(&self, inventory: &mut SchemaInventory) -> Result<()> {
                register_placed_schemas(inventory)
            }

            fn open(&self, _: &Entry, _: &SchemaInventory, _: Version) -> Result<DbHead> {
                Err(Anomaly::from_code(crate::errors::FORMAT_UNSUPPORTED, "Selected extension"))
            }
        }

        let mut catalogs = catalogs();
        catalogs.head_extension = &SelectedHead;
        let head = empty(Uuid::from_u128(42), &catalogs);
        let aligned = catalogs.checkpoint(head.catalog(), &head.meta)?;
        assert!(!catalogs.open_image(&aligned)?.unwrap().placed());

        let admitted = admit_placed_birth(&head.meta)?;
        assert!(admitted.shard_placement().is_absent());
        let image = catalogs.checkpoint(head.catalog(), &admitted)?;
        assert_eq!(catalogs.open_image(&image).unwrap_err().code, crate::errors::FORMAT_UNSUPPORTED);
        Ok(())
    }

    #[test]
    fn never_placed_open_admits_the_pinned_schema_identities() {
        use rtdb_history::admission::AdmittedSchemas;
        use rtdb_value::ordered_hex::hex_bytes;

        let pins: serde_json::Value = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"), "/../../../verification/rtdb/shells/placed-only-descriptors-frozen.json",
        ))).unwrap();
        let pinned = pins["open_schema_ids"].as_object().unwrap();
        let opened = AdmittedSchemas::default().admissions(&host_inventory()).unwrap().unwrap();
        let admitted = opened.schemas().map(|(family, id)| (family.to_owned(), serde_json::Value::String(hex_bytes(&id.0))));
        assert_eq!(&admitted.collect::<serde_json::Map<_, _>>(), pinned);
    }

    #[test]
    fn transaction_batch_admission_does_not_wait_for_placement() {
        use crate::{history::{PlacementSnapshot, PlacementTrailSnapshot}, sections::TxBatch};
        use rtdb_history::admission::AdmittedSchemas;
        use rtdb_value::schema::Schema;

        let inventory = host_inventory();
        let empty = AdmittedSchemas::default();
        let opened = empty.apply(empty.admissions(&inventory).unwrap().unwrap(), &inventory).unwrap();
        assert!(opened.schemas().any(|entry| entry == (TxBatch::NAME, TxBatch::ID)));
        assert!(!opened.schemas().any(|(family, _)| family == PlacementSnapshot::NAME));

        assert!(!opened.schemas().any(|(family, _)| family == PlacementTrailSnapshot::NAME));

        let placement = opened.lazy_admissions(&inventory).unwrap().unwrap();
        assert!(placement.schemas().any(|entry| entry == (PlacementSnapshot::NAME, PlacementSnapshot::ID)));
        assert!(placement.schemas().any(|entry| entry == (PlacementTrailSnapshot::NAME, PlacementTrailSnapshot::ID)));
        assert!(!placement.schemas().any(|(family, _)| family == TxBatch::NAME));
    }

    const PARENT: Uuid = Uuid::from_u128(1);
    const CHILD: Uuid = Uuid::from_u128(2);
    const GROUP: [u8; 16] = [5; 16];

    struct BatchTimes;

    #[async_trait::async_trait]
    impl ForkBatchTime for BatchTimes {
        async fn version_at(&self, head: &HeadState, storage: &Arc<BufferPool>, time: Timestamp) -> Result<Version> {
            crate::persisted::batch_at(head, storage, time).await
        }
    }

    fn catalogs() -> Catalogs {
        let memory = MemoryBudget::new(64 << 20);
        Catalogs {
            batch_times: Arc::new(BatchTimes),
            head_extension: &crate::BaseHead,
            monotonic: rtdb_effects::system::monotonic(),
            store: rtdb_unit_store::memory::writer(), cache: PageCache::new(memory.scope_with_limit(1 << 20)), memory,
            fold_meta_limits: HeadLimits::default(), lineage_keys: rtdb_keys::memory::lineage_keys(),
            successors: Arc::new(NoneFollowed),
        }
    }

    struct NoneFollowed;

    impl FollowedSuccessors for NoneFollowed {
        fn of(&self, _: &DbHead) -> Arc<dyn crate::catalog::Successors> { Arc::new(crate::catalog::NoSuccessors) }
    }

    fn table() -> TableRef { TableRef::new("public", "docs") }

    fn parent_meta() -> DbHead {
        let cut = |position, time| Cut { basis: Basis::new(*PARENT.as_bytes(), position), system_time: Timestamp(time) };
        let define = |generation| BranchTable { generation, ..BranchTable::default() };
        let inventory = host_inventory();
        let admission = rtdb_history::admission::AdmittedSchemas::default().admissions(&inventory).unwrap().unwrap();
        DbHead::genesis(*PARENT.as_bytes()).admit_schemas(admission, &inventory).unwrap().advance(cut(1, 100)).unwrap()
            .define(table(), define(1), Timestamp::MIN).unwrap()
            .advance(cut(2, 200)).unwrap()
            .define(table(), define(2), Timestamp::MIN).unwrap()
    }

    /// The parent's root at its fold's head, as a flush publishes it.
    async fn pinned(catalogs: &Catalogs, meta: &DbHead) -> ForkPin {
        pinned_at(catalogs, meta, Lsn(meta.head().basis.position())).await
    }

    async fn pinned_at(catalogs: &Catalogs, meta: &DbHead, root_lsn: Lsn) -> ForkPin {
        let empty = BoundedCatalog::empty(database_id(PARENT), Default::default(), catalogs.store.clone(), catalogs.lineage_keys.object_names().clone(), Arc::clone(&catalogs.cache));
        let (root, _) = write_root(&empty.with_head_image(meta).unwrap(), &empty, root_lsn, &catalogs.store).await.unwrap();
        rtdb_unit_store::reclaim_ledger::CollectionRecords::new(catalogs.store.as_ref())
            .write_root_register(PARENT, 1, [(root_lsn.0, root.digest)], None).await.unwrap();
        ForkPin { root_lsn, root: root.digest, cap: None, exact: None }
    }

    async fn open_pinned_fork(pin: ForkPin, catalogs: &Catalogs) -> Result<HeadState> {
        let registered = RegisteredRetainedRoot::require(
            catalogs.store.as_ref(), PARENT, logkeeper_contract::Lsn(pin.root_lsn.0), pin.root,
        ).await?;
        open_fork(CHILD, registered, pin.cap, pin.exact, Timestamp(900), catalogs).await
    }

    #[tokio::test]
    async fn a_single_stream_birth_inherits_versions_above_its_pinned_lsn() {
        let catalogs = catalogs();
        let parent = parent_meta();
        let pin = pinned_at(&catalogs, &parent, Lsn(1)).await;
        let child = open_pinned_fork(pin, &catalogs).await.unwrap();
        assert_eq!(child.meta.head().basis.version(), Version(1));
        assert_eq!(child.meta.inherited_birth_version(), Some(Version(2)));
        assert_eq!(child.meta.table(&table()).map(|definition| definition.generation), Some(2));
    }

    #[tokio::test]
    async fn a_single_stream_fork_keeps_reactions_at_its_inherited_version() {
        use crate::row_deadlines::RowDeadlineIndex;
        use rtdb_log::deadline::RowDeadlineRoots;
        use rtdb_store::register::{Db, Pool, RegisterStore};
        use rtdb_typed::{model::TableName, submit::reaction::ReactionInterest};

        let catalogs = catalogs();
        let pin = pinned_at(&catalogs, &parent_meta(), Lsn(1)).await;
        let fork = open_pinned_fork(pin, &catalogs).await.unwrap();
        let objects = RegisterStore::in_memory();
        let pool = Pool::new("pool");
        let source = RowDeadlineIndex::new(&objects, &catalogs.memory, &pool, Db(PARENT));
        let target = RowDeadlineIndex::new(&objects, &catalogs.memory, &pool, Db(CHILD));
        let id = Uuid::from_u128(3);
        let interest = ReactionInterest::new(id, TableName::new("public", "docs").unwrap(), None, None).unwrap();
        let roots = source.stage_reaction_enroll(RowDeadlineRoots::default(), [1; 32], interest, Version(2)).await.unwrap();
        let roots = source.record_reaction_cut(roots, Version(2)).await.unwrap();

        let version = fork.meta.inherited_birth_version().unwrap();
        let inherited = target.stage_fork_reactions(&source, roots, version, [2; 32], None).await.unwrap();
        assert!(target.reaction_enrollment(inherited, id).await.unwrap().is_some());
        assert!(target.reaction_cut(inherited, Version(1)).await.unwrap().is_none());
        assert_eq!(target.reaction_cut(inherited, Version(2)).await.unwrap().unwrap().0, Version(2));
    }

    #[tokio::test]
    async fn a_projected_birth_root_opens_only_its_folded_version_above_the_lsn() {
        use crate::durable_roots::{CappedFork, ColdRoot, ForkCut, ForkRoot};

        let catalogs = catalogs();
        let parent = parent_meta();
        let time = parent.head().system_time;
        let pin = ForkPin { exact: Some((Version(2), time)), ..pinned_at(&catalogs, &parent, Lsn(1)).await };
        let birth_time = Timestamp(900);
        let head = open_pinned_fork(pin, &catalogs).await.unwrap();
        let image = head.catalog().with_head_image(&head.meta).unwrap();
        let (root, _) = write_root(&image, head.catalog(), pin.root_lsn, &catalogs.store).await.unwrap();
        let projected = |position| ColdRoot::Fork(ForkRoot {
            parent: PARENT, at: pin.root_lsn.0, root: pin.root, cut: ForkCut::Exact { position, time, cap: Some(time) },
            depth: 1, window: parent.readable_window(), birth_time, filtered: None,
            shared: Some(CappedFork { owner: CHILD, digest: root.digest, time }),
            custody_edep: None,
        });
        let decode = |root: ColdRoot| match ColdRoot::decode(&root.encode().unwrap()).unwrap() {
            ColdRoot::Fork(fork) => fork,
            _ => panic!("the projected root must decode as a fork"),
        };

        let reopened = open_projected_birth(CHILD, &decode(projected(2)), &catalogs).await.unwrap();
        assert_eq!(reopened.meta.inherited_birth_version(), Some(Version(2)));
        assert!(open_projected_birth(CHILD, &decode(projected(1)), &catalogs).await.is_err());
    }

    #[tokio::test]
    async fn a_fork_child_opens_with_its_parents_definitions_at_the_pin() {
        let catalogs = catalogs();
        let parent = parent_meta();
        let pin = pinned(&catalogs, &parent).await;
        let head = open_pinned_fork(pin, &catalogs).await.unwrap();
        let meta = &head.meta;
        assert_eq!(meta.head().basis, Basis::new(*CHILD.as_bytes(), pin.root_lsn.0));
        assert_eq!(meta.definitions().definition_at(&table(), Timestamp(150)).map(|definition| definition.generation), Some(1),
            "a read before the fork resolves the definition the parent had then");
        assert_eq!(meta.table(&table()).map(|definition| definition.generation), Some(2));
        assert_eq!(meta.admitted_schemas(), parent.admitted_schemas());
    }

    #[tokio::test]
    async fn a_pinned_root_opens_at_the_exact_version_below_it() {
        let catalogs = catalogs();
        let parent = parent_meta();
        let pin = ForkPin { exact: Some((Version(1), Timestamp(100))), ..pinned(&catalogs, &parent).await };
        assert_eq!(pin.root_lsn, Lsn(2));
        let child = open_pinned_fork(pin, &catalogs).await.unwrap();
        assert_eq!(child.meta.table(&table()).map(|definition| definition.generation), Some(1));
    }

    #[tokio::test]
    async fn a_fork_child_keeps_its_parents_admitted_schemas_and_refuses_an_unreadable_schema() {
        use rtdb_value::schema::{Schema, SchemaId};
        use rtdb_history::admission::{SchemaAdmitted, SchemaInventory};

        struct FutureFamily;
        impl Schema for FutureFamily {
            const NAME: &'static str = "rtdb.test.FutureFamily";
            const ID: SchemaId = SchemaId([0xee; 32]);
            fn encode(&self) -> Result<Vec<u8>> { Ok(Vec::new()) }
            fn try_decode(_: &[u8]) -> Result<Self> { Ok(Self) }
        }

        let catalogs = catalogs();
        let at_build = parent_meta();
        let head = open_pinned_fork(pinned(&catalogs, &at_build).await, &catalogs).await.unwrap();
        assert_eq!(head.meta.admitted_schemas(), at_build.admitted_schemas());

        let mut future_inventory = host_inventory();
        future_inventory.add::<FutureFamily>().unwrap();
        let future = SchemaAdmitted::from_single(FutureFamily::NAME, FutureFamily::ID);
        let above_catalogs = self::catalogs();
        let above = parent_meta().admit_schemas(future, &future_inventory).unwrap();
        let refusal = open_pinned_fork(pinned(&above_catalogs, &above).await, &above_catalogs).await.unwrap_err();
        assert!(refusal.is(&Kind::Unsupported(UnsupportedKind::BehindSchema)), "{refusal:?}");
    }

    #[tokio::test]
    async fn a_fork_child_inherits_its_parents_census_register_from_the_pinned_root() {
        use rtdb_format::census::{CensusGroup, CensusRegister};

        let catalogs = catalogs();
        let register = CensusRegister::new(3, vec![CensusGroup { name: "rows".into(), table: rtdb_value::id::TableRef::new("app", "rows"), selector: rtdb_value::place::Selector::Family(vec![1]) }]).unwrap();
        let parent = parent_meta().with_census_register(register.clone());
        let head = open_pinned_fork(pinned(&catalogs, &parent).await, &catalogs).await.unwrap();
        assert_eq!(head.meta.census_register(), &register);
        assert_eq!(head.meta.census_register().digest(), register.digest());
        assert_eq!(head.meta.census_fold().moment_time(), Timestamp(900));
    }
}

