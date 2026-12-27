//! Catalog roots, fork caps and the batch times a catalog serves.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_limit;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod roots_step;

use rtdb_unit_store::unit_store::UnitStore;
use std::sync::Arc;

use crate::catalog::{BoundedCatalog, HeadMemory, root_name};
use rtdb_catalog::CatalogEvent;
use crate::head::HeadState;
use crate::HeadExtension;
use crate::live::LiveIndex;
use rtdb_value::coord::TimedCut as Cut;
use crate::history::{BirthRoot, DbHead, OwnerCounterSnapshot};
use crate::durable_roots::retained::{RegisteredForkBirth, RegisteredRetainedRoot};
use rtdb_unit_store::cache::BufferPool;
use crate::persisted::{BasisHead, BasisRequest, open_basis};
use rtdb_format::trie::TrieConfig;
use {
    rtdb_value::{error::{Anomaly, AnomalyCategory, Kind, Result, UnsupportedKind}, timestamp::Timestamp, coord::{Lsn, Version, Cut as Basis}, position::TransactionKey},
    rtdb_value::object::ObjectRef, rtdb_catalog::publish::{ForkEdge, RootPublish},
};
use uuid::Uuid;

use crate::catalog::{PageCache, database_id};
use roots_step::{Imported, Owner, Request, Writing};
use rtdb_catalog::Successors;
use rtdb_layout::FIXED;
use rtdb_unit_store::unit_name::UnitName;

/// Where replay reads the catalog root it opens from.
#[derive(Clone)]
pub struct Catalogs {
    pub store: Arc<UnitStore>,
    pub head_extension: &'static dyn HeadExtension,
    pub cache: Arc<PageCache>,
    /// The budget the transaction state's decisions charge.
    pub memory: Arc<rtdb_budget::memory::MemoryBudget>,
    /// The execution memory of the whole node, which pays for the root pages that an opened head keeps. They take none of the
    /// database's fair share of it.
    pub head_memory: Arc<rtdb_budget::memory::MemoryBudget>,
    /// The same erase-ledger authority the writer uses when preparing a lineage-mask record.
    pub erase_reader: Arc<rtdb_erase_ledger::erase_ledger::ErasureReader>,
    /// The caps on the fold metadata's maps, which an installed root does not carry.
    pub fold_meta_limits: crate::meta::HeadLimits,
    /// The key of the database's lineage, which every head it opens derives iids under.
    pub lineage_keys: rtdb_keys::lineage::LineageKeys,
    /// The successors each head of the database reads its files through.
    pub successors: Arc<dyn FollowedSuccessors>,
    pub monotonic: Arc<dyn bijection_effects::Monotonic>,
}

impl Catalogs {
    pub fn head_codec(&self) -> &'static dyn HeadExtension {
        self.head_extension
    }

    /// What pays for one opened head.
    fn charge(&self) -> Arc<HeadMemory> { HeadMemory::new(self.erase_reader.database(), Arc::clone(&self.head_memory)) }

    /// The catalog of `root`, which the node pays for as long as a head derived from it lives.
    async fn install(&self, root: ObjectRef) -> Result<BoundedCatalog> {
        BoundedCatalog::install_charged(root, Arc::clone(&self.store), self.lineage_keys.object_names().clone(), Arc::clone(&self.cache),
            self.head_codec(), self.charge()).await
    }

    pub fn schemas(&self) -> Result<rtdb_history::admission::SchemaInventory> {
        self.head_codec().inventory()
    }

    fn open_image(&self, catalog: &BoundedCatalog) -> Result<Option<DbHead>> {
        catalog.head_image_with(self.head_codec(), &self.schemas()?)
    }

    pub fn checkpoint(&self, catalog: &BoundedCatalog, head: &DbHead) -> Result<BoundedCatalog> {
        let extension = self.head_codec();
        let inventory = extension.inventory()?;
        catalog.with_head_image_with(head, extension, &inventory)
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
    let head = HeadState::empty(database_id(database), DbHead::genesis_with_limits(*database.as_bytes(), catalogs.fold_meta_limits),
        &catalogs.store, Arc::clone(&catalogs.cache), TrieConfig::default(), catalogs.lineage_keys.clone());
    let catalog = head.catalog().using_head_codec(catalogs.head_codec()).charged_to(catalogs.charge());
    catalogs.following(head.with_catalog(Arc::new(catalog)))
}

/// A published root that cannot be installed: the caller quarantines the database id. A root whose admitted schema
/// this node cannot read is not this refusal but `UnsupportedKind::BehindSchema`, which redirects the database to a node
/// that reads it.
fn install_refused(detail: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::INSTALL_REFUSED, format!("The published root cannot be installed: {detail}"))
}

/// What an opener is told of an install that failed. Unavailable storage refuses nothing deterministically: the caller retries
/// the install. An image whose head admits a schema this build cannot read says so itself (the opening of the head checks it first).
fn install_failed(error: Anomaly) -> Anomaly {
    let category = error.category();
    let told = roots_step::is_told(
        category == AnomalyCategory::Unavailable, category == AnomalyCategory::Busy,
        error.is(&Kind::Unsupported(UnsupportedKind::BehindSchema)), error.code == rtdb_erase_ledger::errors::FORMAT_UNSUPPORTED,
    );
    if told { error } else { install_refused(&error) }
}

#[allow(clippy::expect_used, reason = "The families are a fixed list with distinct names, so none is refused as a duplicate.")]
pub fn base_inventory() -> rtdb_history::admission::SchemaInventory {
    let mut inventory = rtdb_history::admission::SchemaInventory::default();
    inventory.add_lazy::<crate::history::ReservationSnapshot>().expect("unique schema family");
    inventory.add_lazy::<rtdb_format::log_record::reservation::ReservationRecord>().expect("unique schema family");
    inventory.add_lazy::<rtdb_format::log_record::Record>().expect("unique schema family");
    inventory.add::<rtdb_history::Entry>().expect("unique schema family");
    inventory.add::<rtdb_history::admission::SchemaAdmitted>().expect("unique schema family");
    inventory.add::<rtdb_history::lineage::Birth>().expect("unique schema family");
    inventory.add::<rtdb_history::lineage::ForkCatalog>().expect("unique schema family");
    inventory.add::<rtdb_history::lineage::ForkBirthProof>().expect("unique schema family");
    inventory.add::<rtdb_history::lineage::ForkPinned>().expect("unique schema family");
    inventory.add::<rtdb_history::lineage::ForkReleased>().expect("unique schema family");
    inventory.add::<rtdb_history::lineage::ForkMaterialized>().expect("unique schema family");
    inventory.add::<rtdb_history::lineage::Restored>().expect("unique schema family");
    inventory.add::<crate::sections::HistoryPin>().expect("unique schema family");
    inventory.add::<crate::sections::HistoryPinReleased>().expect("unique schema family");
    inventory.add::<crate::sections::HistoryPinRequestRefused>().expect("unique schema family");
    inventory.add_lazy::<crate::sections::HistoryPinRejected>().expect("unique schema family");
    inventory.add::<crate::sections::HistoryWindow>().expect("unique schema family");
    inventory.add::<crate::sections::HistoryFloorRaised>().expect("unique schema family");
    inventory.add::<crate::sections::Punctured>().expect("unique schema family");
    inventory.add::<crate::history::lineage_mask::LineageMask>().expect("unique schema family");
    inventory.add::<crate::sections::TextEraseCorrections>().expect("unique schema family");
    inventory.add::<crate::sections::TextWriteUpdates>().expect("unique schema family");
    inventory.add::<crate::sections::RowAddresses>().expect("unique schema family");
    inventory.add::<crate::history::RowAddressHistory>().expect("unique schema family");
    inventory.add::<crate::history::GroupedExpiryCarries>().expect("unique schema family");
    inventory.add::<crate::sections::CensusRegisterEdit>().expect("unique schema family");
    inventory.add::<crate::sections::CensusSnapshot>().expect("unique schema family");
    inventory.add::<crate::census::CensusHostRegister>().expect("unique schema family");
    inventory.add::<crate::sections::CatalogPublish>().expect("unique schema family");
    inventory.add::<crate::sections::RootCovered>().expect("unique schema family");
    inventory.add::<crate::sections::RootPublish>().expect("unique schema family");
    inventory.add::<crate::sections::Removed>().expect("unique schema family");
    inventory.add::<crate::sections::FlushCut>().expect("unique schema family");
    inventory.add::<crate::sections::SketchesDropped>().expect("unique schema family");
    inventory.add::<crate::sections::TxBatch>().expect("unique schema family");
    inventory.add::<rtdb_format::event::EventAdmission>().expect("unique schema family");
    inventory.add::<crate::history::TableDefinitions>().expect("unique schema family");
    inventory.add::<crate::history::ScopedHoldEdit>().expect("unique schema family");
    inventory.add::<crate::history::StagingRootEdit>().expect("unique schema family");
    inventory.add_lazy::<rtdb_format::event::DecisionBinding>().expect("unique schema family");
    inventory.add_lazy::<crate::history::GlobalGenerations>().expect("unique schema family");
    inventory.add_lazy::<crate::history::SetGlobals>().expect("unique schema family");
    inventory.add_lazy::<crate::history::OwnerCounterEdit>().expect("unique schema family");
    inventory.add_lazy::<crate::history::OwnerCounterSnapshot>().expect("unique schema family");
    inventory.add_lazy::<crate::history::custody_edep::EdepHeadRestore>().expect("unique schema family");
    inventory.add_lazy::<crate::history::custody_edep::CustodyEdep>().expect("unique schema family");
    inventory.add_lazy::<crate::history::custody_edep::CustodyEdepHistory>().expect("unique schema family");
    inventory.add::<crate::history::DecidedThrough>().expect("unique schema family");
    inventory.add::<crate::history::IndexRows>().expect("unique schema family");
    inventory.add::<crate::history::GenerationFloorSection>().expect("unique schema family");
    inventory.add_lazy::<crate::history::PrincipalRevocationCheckpoint>().expect("unique schema family");
    inventory.add_lazy::<crate::history::FenceFloors>().expect("unique schema family");
    inventory.add_lazy::<crate::history::FenceEdits>().expect("unique schema family");
    inventory.add_lazy::<crate::history::FencesEnrolled>().expect("unique schema family");
    inventory.add_lazy::<crate::history::WakeupRetirements>().expect("unique schema family");
    inventory.add_lazy::<crate::history::StructuralEpochHistory>().expect("unique schema family");
    inventory.add_lazy::<crate::history::ColdArchiveIndex>().expect("unique schema family");
    inventory.add_lazy::<crate::history::InstantSeriesManifest>().expect("unique schema family");
    inventory.add_lazy::<crate::history::InstantSeriesDelta>().expect("unique schema family");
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

/// The head opened from a published root: the catalog and fold metadata `HeadState::install` restores, the state after the
/// record at `through`, with an empty live index above it.
/// Every failure but unavailable storage and an unreadable schema is refused `INSTALL_REFUSED`.
pub async fn open(root: ObjectRef, root_publish: &RootPublish, catalogs: &Catalogs) -> Result<HeadState> {
    let refused = |detail: &dyn std::fmt::Display| install_refused(detail);
    if !super::readback::names_publication(root.name.seq, root_publish.through.0, &root.digest, &root_publish.root) {
        return Err(refused(&"the catalog object does not name its published cut and digest"));
    }
    let flushed = root_publish.frontier.transaction_key(root_publish.t_through)
        .ok_or_else(|| refused(&"a published position exceeds the transaction id range"))?;
    let head = HeadState::install_with(root, &catalogs.store, Arc::clone(&catalogs.cache),
        LiveIndex::new(Some(flushed), TrieConfig::default()), catalogs.lineage_keys.clone(), catalogs.head_codec(), Some(catalogs.charge()),
        |catalog| catalogs.open_image(catalog)).await
        .map_err(install_failed)?
        .with_limits(catalogs.fold_meta_limits)?;
    if !head.catalog().matches_publication(root_publish).map_err(|error| refused(&error))? {
        return Err(refused(&"the installed catalog does not match its publication"));
    }
    if head.catalog().database_id() != database_id(Uuid::from_bytes(head.meta.head().basis.database_id())) {
        return Err(refused(&"the installed fold belongs to another database"));
    }
    if !super::readback::covered_head(
        head.meta.head().basis.version().0, root_publish.frontier.0, head.meta.head().system_time.0, root_publish.t_through.0,
    ) {
        return Err(refused(&"the installed fold metadata disagrees with the published frontier or system time"));
    }
    Ok(catalogs.following(head))
}

/// A fork child's head: a registered parent root, read in place, checked against the pinned digest, and
/// re-incarnated so the child's cuts name new pages under its own database id while unchanged pages keep the parent's.
/// The child's head, catalog and live index stand at the version of that root, never at its position in the parent's log.
/// The child's fold metadata inherits the version chosen by History on the pinned parent root.
/// History compares the selected data time and version to the root's own floors.
/// Its history floor is the parent's once the pinned root's `RootPublish` is folded.
/// A valid-time limit clips inherited data before a child reads or materializes it.
/// Returns the child head together with the recorded parent cut before rebasing it onto the child.
pub async fn open_fork(
    database: Uuid, registered: RegisteredRetainedRoot, cap: Option<Timestamp>, exact: Option<(Version, Timestamp)>,
    valid_time: Option<Timestamp>, birth_time: Timestamp, catalogs: &Catalogs,
) -> Result<(HeadState, Cut)> {
    let (_, root) = registered.image(&catalogs.store).await?;
    let (head, cut, _) = open_inherited_catalog(
        database, registered.database(), root.root_publish, cap, exact, valid_time, birth_time, catalogs,
    ).await?;
    Ok((head, cut))
}

/// Opens a fork's exact registered image and checks the requested cut using the image's own retention bounds.
pub async fn open_fork_basis(
    registered: RegisteredRetainedRoot, request: BasisRequest, ceiling: Option<Version>, catalogs: &Catalogs,
) -> Result<(HeadState, RootPublish, rtdb_history::basis::OpenedBasis<()>)> {
    let (_, root_ref) = registered.image(catalogs.store.as_ref()).await?;
    open_published_basis(registered.database(), root_ref.root_publish, request, ceiling, catalogs).await
}

async fn open_published_basis(
    parent: Uuid, publish: RootPublish, request: BasisRequest, ceiling: Option<Version>, catalogs: &Catalogs,
) -> Result<(HeadState, RootPublish, rtdb_history::basis::OpenedBasis<()>)> {
    if ceiling.is_some_and(|version| !publish.covers_version(version)) {
        return Err(Anomaly::from_code(
            crate::errors::FORK_PAST_ROOT, "The registered fork image does not cover the observed head",
        ));
    }
    let head = open(root(parent, &publish), &publish, catalogs).await?;
    let storage = Arc::new(BufferPool::new(Arc::clone(&catalogs.store), BATCH_LOOKUP_POOL_BYTES, Arc::clone(&catalogs.monotonic)));
    let selected = open_basis(
        &head, &storage, BasisHead::Applied(publish.frontier), request,
        Version(publish.writer_history_floor), Timestamp::MIN, None, (),
    ).await?;
    Ok((head, publish, selected))
}

/// The cut of the parent that `pin` asks for.
fn asked_basis(pin: &ForkPin) -> BasisRequest {
    match roots_step::request(pin.exact.map(|(version, _)| version.0), pin.cap.map(|time| time.0)) {
        Request::Exact(version) => BasisRequest::Exact(Version(version)),
        Request::AsOf(time) => BasisRequest::AsOf(Timestamp(time)),
        Request::Head => BasisRequest::Head,
    }
}

/// The child on `parent`'s catalog, the parent's cut, and the counters that `parent` owed there. The child does not hold
/// them: `parent` delivers them itself, unless it is lost.
#[allow(clippy::too_many_arguments)]
async fn open_inherited_catalog(
    database: Uuid, parent: Uuid, publish: RootPublish, cap: Option<Timestamp>, exact: Option<(Version, Timestamp)>,
    valid_time: Option<Timestamp>, birth_time: Timestamp, catalogs: &Catalogs,
) -> Result<(HeadState, Cut, OwnerCounterSnapshot)> {
    let refused = |detail: &dyn std::fmt::Display| install_refused(detail);
    let pin = ForkPin { root_lsn: publish.through, root: publish.root, cap, exact };
    let (parent_head, publication, selected) = open_published_basis(parent, publish, asked_basis(&pin), None, catalogs).await?;
    let parent_meta = &parent_head.meta;
    let recorded = selected.recorded_time().unwrap_or(Timestamp::MIN);
    if !roots_step::is_met(pin.exact.map(|asserted| (selected.cut().version(), recorded) == asserted)) {
        return Err(Anomaly::from_code(crate::errors::FORK_PAST_ROOT, "The fork's cut disagrees with its registered history"));
    }
    let cut = Cut { basis: selected.cut(), system_time: recorded };
    let catalog = parent_head.catalog().reincarnate(database_id(database), publication.frontier)?
        .with_published(parent_meta.head().system_time, parent_meta.retention().readable_window(), None);
    let tx_id = publication.frontier.tx_id().ok_or_else(|| refused(&"the fork's version exceeds the transaction id range"))?;
    let edge = ForkEdge { predecessor: database_id(parent), through: pin.root_lsn, frontier: publication.frontier, evidence: pin.root };
    let root = BirthRoot { version: publication.frontier, time: publication.t_through };
    let mut meta = DbHead::fork_child_at_root_with_valid_time(parent_meta, *parent.as_bytes(), *database.as_bytes(), pin.root_lsn, root, Some(cut), pin.cap.or(selected.effective_cap()), valid_time, edge, catalogs.fold_meta_limits)
        .map_err(|error| refused(&error))?;
    let system_time = meta.head().system_time;
    // A cap this birth adds hides parent rows the parent's census counts, so that census is not the child's.
    if roots_step::adds_cap(meta.fork_caps().len(), parent_meta.fork_caps().len()) {
        let deferred = Cut { basis: Basis::new(*database.as_bytes(), cut.basis.position()), system_time: cut.system_time };
        meta.census_fold_mut().defer_boundary(deferred);
    }
    meta.census_fold_mut().start_at(birth_time);
    let head = HeadState::from_parts(catalog, Arc::new(meta), LiveIndex::new(Some(TransactionKey { tx_id, system_time }), TrieConfig::default()),
        catalogs.lineage_keys.clone())?;
    Ok((catalogs.following(head), cut, parent_meta.owner_counters_through(cut.basis.version())))
}

/// Keep the selected parent cut alongside the rebased child.
pub async fn open_fork_birth(registered: &RegisteredForkBirth, catalogs: &Catalogs) -> Result<(HeadState, Cut)> {
    let database = registered.database();
    let fork = registered.fork();
    let (mut head, selected, counters) = if let Some(parent) = registered.inherited_parent_root()? {
        let cap = fork.as_of();
        let exact = fork.cut.exact().map(|cut| (Version(cut.position), cut.time));
        let valid_time = fork.valid_time();
        let (_, root) = parent.image(&catalogs.store).await?;
        if root.owed != fork.owed {
            return Err(install_refused("The fork changed the obligations of its registered checkpoint"));
        }
        if root.root_publish.frontier != fork.frontier {
            return Err(install_refused("The fork names another version than the one its registered root covers"));
        }
        open_inherited_catalog(database, parent.database(), root.root_publish, cap, exact, valid_time, fork.birth_time, catalogs).await?
    } else {
        let head = open_projected_birth(database, fork, catalogs).await?;
        let version = head.meta.inherited_birth_version().ok_or_else(|| install_refused("The projection has no parent cut"))?;
        let system_time = fork.filtered.as_ref().map(|image| image.time)
            .or_else(|| fork.shared.as_ref().map(|image| image.time))
            .ok_or_else(|| install_refused("The projection has no recorded time"))?;
        (head, Cut { basis: Basis::new(fork.parent.into_bytes(), version.0), system_time }, OwnerCounterSnapshot::default())
    };
    let lineage = rtdb_lineage::lineage_secrets::lineage_of(&catalogs.store, database).await?.into_bytes();
    let parent = head.meta.ancestors().first().map(|parent| parent.database_id);
    if !roots_step::belongs(head.meta.lineage_id().0 == lineage, parent == Some(fork.parent.into_bytes())) {
        return Err(install_refused("The fork catalog belongs to another lineage or parent"));
    }
    let path = registered.path_at(&catalogs.store, selected.basis.version()).await?;
    let loss = matches!(fork.cut, crate::durable_roots::ForkCut::DeclaredLoss { .. });
    // The successor of a lost database goes on with its rows. Where the path ends in a fork, the lost fork had no root of its
    // own yet: the catalog is its parent's, whose rows the fork never had.
    if !(loss && path.terminal == rtdb_lineage::lineage::Birth::DeclaredLoss) { head = head.without_exempt_rows()?; }
    if let crate::durable_roots::ForkCut::DeclaredLoss { lost, .. } = fork.cut {
        head = succeed_loss(head, lost, path, counters);
    }
    head = catalogs.following(witnessed_head(head, fork.witnessed_floor));
    Ok((head, selected))
}

/// `head` with the time that its parent was witnessed at, which the child never goes back behind.
fn witnessed_head(head: HeadState, floor: Option<Timestamp>) -> HeadState {
    let Some(floor) = floor else { return head };
    let meta = head.meta.witnessed(floor);
    head.with_meta(Arc::new(meta))
}

/// The head of a birth that succeeds `lost`, over the losses of its `path`.
fn succeed_loss(
    head: HeadState, lost: Uuid, path: rtdb_lineage::lineage::BirthPath, counters: OwnerCounterSnapshot,
) -> HeadState {
    let losses: Vec<_> = path.losses.into_iter().map(Uuid::into_bytes).collect();
    let mut meta = DbHead::clone(&head.meta).succeeding_loss(lost.into_bytes()).inheriting_losses(&losses);
    // Every hop down to the catalog is a loss, so the database that owes the counters is gone. The parent of a lost
    // fork still delivers its own.
    if path.terminal == rtdb_lineage::lineage::Birth::DeclaredLoss { meta = meta.taking_over_counters(counters); }
    head.with_meta(Arc::new(meta))
}

async fn open_projected_birth(database: Uuid, fork: &crate::durable_roots::ForkRoot, catalogs: &Catalogs) -> Result<HeadState> {
    let refused = |detail: &str| install_refused(detail);
    let tx_id = fork.frontier.tx_id().ok_or_else(|| refused("the fork's version exceeds the transaction id range"))?;
    let owner = fork.catalog_owner();
    let catalog = catalogs.install(fork.catalog_root()).await?;
    let meta = catalogs.open_image(&catalog)?.ok_or_else(|| refused("the fork root records no head"))?;
    let edge = ForkEdge { predecessor: database_id(fork.parent), through: Lsn(fork.at), frontier: fork.frontier, evidence: fork.root };
    let depth = roots_step::birth_depth(fork.filtered.is_some(), fork.depth);
    if catalog.database_id() != database_id(owner)
        || meta.lineage().birth_edge() != Some(edge) || meta.lineage().fork_depth() != depth
        || meta.head().basis != Basis::new(*owner.as_bytes(), fork.frontier.0)
        || catalog.at() != fork.frontier
    {
        return Err(refused("the catalog does not match the fork it belongs to"));
    }
    require_projected_cut(&meta, fork)?;
    let (catalog, meta) = own_projection(database, fork, catalog, meta)?;
    let flushed = TransactionKey { tx_id, system_time: meta.head().system_time };
    stand(catalog, meta, flushed, fork.witnessed_floor, catalogs)
}

/// Refuses a projection that does not record the cut that `fork` inherits, with the census of its rows there.
fn require_projected_cut(meta: &DbHead, fork: &crate::durable_roots::ForkRoot) -> Result<()> {
    let inherited = meta.inherited_birth_version();
    if let crate::durable_roots::ForkCut::Exact { position, .. } = fork.cut
        && inherited != Some(Version(position))
    {
        return Err(install_refused("the catalog does not record the fork's exact inherited version"));
    }
    if let Some(image) = &fork.filtered
        && (inherited != Some(Version(image.position)) || meta.filtered_birth_census().is_none_or(|birth| !roots_step::census_fits(
            birth.position, image.position, birth.time == image.time, birth.aggregate.register() == meta.census_register(),
        )))
    {
        return Err(install_refused("the filtered root has no census for its birth cut and register"));
    }
    if !roots_step::is_met(fork.shared.as_ref().map(|image| meta.census_fold().time() == image.time)) {
        return Err(install_refused("the shared root has no census at its cap"));
    }
    Ok(())
}

/// The projection as `database`'s own: the one that was made for it, or the one of the lost fork that it succeeds.
fn own_projection(
    database: Uuid, fork: &crate::durable_roots::ForkRoot, catalog: BoundedCatalog, meta: DbHead,
) -> Result<(BoundedCatalog, DbHead)> {
    let lost = matches!(fork.cut, crate::durable_roots::ForkCut::DeclaredLoss { .. });
    match roots_step::owner_of(fork.catalog_owner() == database, lost) {
        Owner::Foreign => Err(install_refused("the catalog belongs to another database")),
        Owner::Lost => {
            let mut meta = meta.rebase_fork_birth(*database.as_bytes())?;
            meta.census_fold_mut().start_at(fork.birth_time);
            if let Some(mut birth) = meta.filtered_birth_census().cloned() {
                birth.aggregate = meta.census_fold().aggregate().clone();
                meta = meta.with_filtered_birth_census(birth);
            }
            Ok((catalog.reincarnate(database_id(database), fork.frontier)?, meta))
        }
        Owner::Own if meta.census_fold().moment_time() != fork.birth_time =>
            Err(install_refused("the fork root's census moment time does not match its birth time")),
        Owner::Own => Ok((catalog, meta)),
    }
}

/// The head of a birth on `catalog`, with nothing live above `flushed`, which no witnessed time is taken back from.
fn stand(
    catalog: BoundedCatalog, meta: DbHead, flushed: TransactionKey, witnessed: Option<Timestamp>, catalogs: &Catalogs,
) -> Result<HeadState> {
    let live = LiveIndex::new(Some(flushed), TrieConfig::default());
    let meta = match witnessed { Some(floor) => meta.witnessed(floor), None => meta };
    let head = HeadState::from_parts(catalog, Arc::new(meta.with_limits(catalogs.fold_meta_limits)?), live, catalogs.lineage_keys.clone())?;
    Ok(catalogs.following(head))
}

/// A regional replacement's head, opened from its `Imported` birth root: the catalog the certified image was projected
/// into at the certified cut, checked against the root's publication.
/// It names the root's owner at the cut's version, with no fork edge and no fork depth, succeeding the source's
/// declared loss. An in-Cell successor of a replacement that never flushed, directly or through further successors that
/// never flushed either, re-identifies it as its own and records each of those losses as an ancestor at the cut, so that
/// an erase any of them acknowledged covers the versions inherited here.
/// The aligned stream continues it at position one with the version after the cut's.
pub async fn open_imported_birth(
    database: Uuid, imported: &crate::durable_roots::ImportedRoot, catalogs: &Catalogs,
) -> Result<HeadState> {
    let refused = |detail: &dyn std::fmt::Display| install_refused(detail);
    let publish = &imported.root_publish;
    let version = imported.birth_version();
    let flushed = version.transaction_key(publish.t_through)
        .ok_or_else(|| refused(&"the imported cut exceeds the transaction id range"))?;
    let mut catalog = catalogs.install(imported.catalog_root()).await?;
    if !catalog.matches_publication(publish).map_err(|error| refused(&error))? {
        return Err(refused(&"the imported catalog does not match its publication"));
    }
    let mut meta = catalogs.open_image(&catalog)?.ok_or_else(|| refused(&"the imported root records no head"))?;
    require_certified(&catalog, &meta, imported)?;
    if imported.owner != database {
        (catalog, meta) = succeed_import(database, imported, catalog, meta, catalogs).await?;
    }
    stand(catalog, meta, flushed, imported.witnessed_floor, catalogs)
}

/// Refuses a catalog that is not the one that the certificate of `imported` was given for.
fn require_certified(catalog: &BoundedCatalog, meta: &DbHead, imported: &crate::durable_roots::ImportedRoot) -> Result<()> {
    let version = imported.birth_version();
    let lineage = meta.lineage();
    let certified = roots_step::is_certified(Imported {
        database: catalog.database_id() == database_id(imported.owner),
        forked: lineage.birth_edge().is_some(),
        depth: lineage.fork_depth(),
        source: lineage.succeeds_loss() == Some(*imported.binding.source.as_bytes()),
        lineage: lineage.id().0 == *imported.binding.lineage.as_bytes(),
        cut: meta.head().basis == Basis::new(*imported.owner.as_bytes(), version.0),
        time: meta.head().system_time == imported.root_publish.t_through,
        version: catalog.at() == version,
    });
    if certified { Ok(()) } else { Err(install_refused("the imported catalog does not match the cut it was certified at")) }
}

/// The image of a replacement that never flushed, as the one of `database`, which succeeds it over declared losses.
async fn succeed_import(
    database: Uuid, imported: &crate::durable_roots::ImportedRoot, catalog: BoundedCatalog, meta: DbHead, catalogs: &Catalogs,
) -> Result<(BoundedCatalog, DbHead)> {
    let version = imported.birth_version();
    let lost = imported.lost.ok_or_else(|| install_refused("an imported catalog belongs to another database"))?;
    let path = rtdb_lineage::lineage::birth_path(&catalogs.store, database, imported.owner, version.0).await?;
    let through_losses = path.terminal == rtdb_lineage::lineage::Birth::DeclaredLoss;
    // The reference is read only where the path is one of losses.
    let referred = through_losses
        && rtdb_lineage::lineage::birth_root_reference(&catalogs.store, imported.owner, database).await?
            == Some((0, imported.root_publish.root));
    if !roots_step::records_path(through_losses, referred) {
        return Err(install_refused("the imported catalog lacks its recorded loss path or birth reference"));
    }
    let mut losses = path.losses;
    losses.push(imported.owner);
    if losses.first() != Some(&lost) {
        return Err(install_refused("the lineage records another loss than the imported root names"));
    }
    let losses: Vec<_> = losses.into_iter().map(Uuid::into_bytes).collect();
    let meta = meta.imported_birth(*database.as_bytes(), *lost.as_bytes())?.sharing_imported(&losses, version);
    Ok((catalog.reincarnate(database_id(database), version)?, meta))
}

/// The buffer pool a capped fork's open reads the parent root's batch times through.
const BATCH_LOOKUP_POOL_BYTES: usize = 16 << 20;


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
        return Ok(Some(CatalogEvent::Removed { table_oid: removed.table_oid, names: removed.names }));
    }
    if let Some(dropped) = sections.decode_section::<crate::sections::SketchesDropped>()? {
        return Ok(Some(CatalogEvent::DropSketches(dropped.tables)));
    }
    Ok(None)
}

/// The largest page of a new root. An opener reads each page whole, and a sixteenth is left for what sealing adds.
pub const ROOT_PAGE_BYTES: usize = rtdb_blob::WHOLE_OBJECT_BYTES / 16 * 15;

/// Refuses a root of which one page is larger than `limit`. The older root stays, and the database opens from it and its log.
fn require_whole_reads(pages: impl IntoIterator<Item = usize>, limit: usize) -> Result<()> {
    match page_limit::beyond(&pages.into_iter().collect::<Vec<_>>(), limit) {
        None => Ok(()),
        Some(largest) => Err(Anomaly::from_code(crate::errors::ROOT_PAGE_UNREADABLE,
            format!("A page of the new root holds {largest} bytes, and a database opens only with pages of up to {limit}"))),
    }
}

/// Writes the catalog pages named since `since`, its sketch pages first, ending with the top page named for the cut
/// `through`, and returns the root an `RootPublish` with that `through` names with the image it is the root of: `catalog`
/// holding each sketch page by the digest storing it gave, which is what the root commits to.
///
/// Every root of a writer, a fork, an import and a rebuild is written here, and the first step reads the image back as an
/// opener does ([`BoundedCatalog::require_openable`]), so no root is stored whose schema, statistics or head this build cannot read.
///
/// Each call draws the salt of its top page, so two roots written from one state have two digests. The answered image holds it.
///
/// Page numbers go on from the last published root, so an attempt that died or was given up can hold a number that this image
/// takes for another page. The image then moves past every number that was ever taken, as it does past a retired one.
/// So does a name that holds a page which no key opens, as an attempt leaves it whose bytes arrived after its keyring was retired.
/// A name whose admission register is damaged or has no revision left refuses like a taken one, so the image passes it as well.
/// The search fails only when no page number is left.
pub async fn write_root(
    catalog: &BoundedCatalog,
    since: &BoundedCatalog,
    through: rtdb_value::coord::Lsn,
    store: &Arc<UnitStore>,
) -> Result<(ObjectRef, BoundedCatalog)> {
    write_salted(&catalog.with_drawn_salt(store.keys().entropy().as_ref())?, since, through, store).await
}

/// Stores again the pages of the root that `published` names, from the catalog that it was written as or read from. Such a
/// catalog keeps the salt of its page. `None` says that the catalog makes another root than the published one, or that the
/// published one was retired since. No page of another root is stored then.
pub async fn rewrite_root(
    catalog: &BoundedCatalog, since: &BoundedCatalog, published: &RootPublish, store: &Arc<UnitStore>,
) -> Result<Option<(ObjectRef, BoundedCatalog)>> {
    catalog.require_delta(since, published.through)?;
    catalog.require_openable()?;
    match write_candidate(catalog, since, published.through, store, Some(published.root)).await {
        Err(error) if error.code == rtdb_unit_store::retirement::ADMISSION_CLOSED => Ok(None),
        written => written,
    }
}

async fn write_salted(
    catalog: &BoundedCatalog, since: &BoundedCatalog, through: Lsn, store: &Arc<UnitStore>,
) -> Result<(ObjectRef, BoundedCatalog)> {
    catalog.require_delta(since, through)?;
    catalog.require_openable()?;
    let mut candidate = catalog.clone();
    let mut inventory = None;
    loop {
        let refusal = match write_candidate(&candidate, since, through, store, None).await {
            Err(error) if is_spent_name(&error) => error,
            written => return written?.ok_or_else(rootless),
        };
        // One scan, only after a permanent refusal. Include the whole previous
        // preparation, even names that have not yet reached the provider.
        let mut state = match inventory {
            None => catalog.admitted(store).await?,
            Some(saved) => saved,
        };
        // Closed tops are opaque. Charge each refusal against the same
        // finite inventory even when it discloses no child ordinal.
        let shift = super::readback::retry(
            since.next_page(), catalog.next_page(), candidate.next_page(), &mut state, refusal,
        )?.ok_or(super::decision::PageLimit)?;
        inventory = Some(state);
        candidate = catalog.with_shifted_fresh_pages(since.next_page(), shift)?;
    }
}

/// Whether the refusal says that a name never takes these bytes: it is retired, or it holds others.
fn is_spent_name(refusal: &Anomaly) -> bool {
    refusal.code.is_one_of(&[rtdb_unit_store::retirement::ADMISSION_CLOSED, rtdb_blob::error::IMMUTABLE_OBJECT_CONFLICT])
}

/// `None`, with nothing of the delta stored, where `published` is given and the delta ends in another root.
async fn write_candidate(
    catalog: &BoundedCatalog, since: &BoundedCatalog, through: Lsn, store: &UnitStore, published: Option<rtdb_value::hash::Digest>,
) -> Result<Option<(ObjectRef, BoundedCatalog)>> {
    let mut sealed = catalog.with_sealed_sketches(store).await?;
    sealed.prepare_series_delta(since).await?;
    let delta = sealed.write_delta(since, through)?;
    let root = delta.root().ok_or_else(rootless)?;
    let writing = roots_step::writing(published.map(|published| published == root.digest));
    if matches!(writing, Writing::Other) { return Ok(None); }
    let pages = delta.objects()?;
    // The pages of a published root are written again as they are.
    if matches!(writing, Writing::New) { require_whole_reads(pages.iter().map(|(_, bytes)| bytes.len()), ROOT_PAGE_BYTES)?; }
    for (key, bytes) in pages {
        put_page(store, key, bytes).await?;
    }
    Ok(Some((root, sealed.stored_series()?)))
}

/// Stores a page of a root under its number. Late bytes of an attempt whose keyring is retired hold a name and open for
/// nobody, so such a name refuses like any other that holds another page, and a new root passes it.
pub(in crate::catalog) async fn put_page(store: &UnitStore, key: rtdb_blob::key::ObjectKey, bytes: bytes::Bytes) -> Result<rtdb_unit_store::StoredUnit> {
    match store.put_unit(&UnitName::new(key.clone())?, &FIXED, bytes).await {
        Ok(stored) => Ok(stored),
        Err(error) if store.holds_another_unit(&key, &error).await? => Err(rtdb_blob::error::Error::ConflictingObject(key.to_string()).into()),
        Err(error) => Err(error.into()),
    }
}

fn rootless() -> Anomaly { Anomaly::from_code(crate::errors::INVALID_FLUSH, "A catalog delta always ends with its top page") }

#[cfg(test)]
mod tests {
    use crate::catalog::PageCache;
    use rtdb_value::position::TxId;
    use rtdb_value::coord::TimedCut as Cut;
    use crate::meta::{BranchTable, HeadLimits};
    use {rtdb_budget::memory::MemoryBudget, rtdb_value::{id::TableRef, timestamp::Timestamp, coord::Cut as Basis}};

    use super::*;

    #[test]
    fn base_inventory_registers_the_build_schema_families() {
        use rtdb_value::schema::Schema;
        let inventory = base_inventory();
        assert!(inventory.reads(rtdb_history::Entry::NAME, rtdb_history::Entry::ID));
        assert!(inventory.reads(rtdb_history::admission::SchemaAdmitted::NAME, rtdb_history::admission::SchemaAdmitted::ID));
        assert!(inventory.reads(rtdb_history::lineage::Birth::NAME, rtdb_history::lineage::Birth::ID));
        assert!(!inventory.reads(crate::catalog::RETIRED_RESTORE_CAUSE, rtdb_value::schema::SchemaId([0x83; 32])));
        let registered: std::collections::BTreeSet<_> =
            inventory.write_schemas().chain(inventory.lazy_write_schemas()).map(|(family, _)| family).collect();
        for family in crate::history::IndexHead::families() {
            assert!(registered.contains(family), "{family} is folded from the log but never admitted");
        }
    }

    #[test]
    fn an_empty_checkpoint_keeps_the_exact_eager_batch_admission() -> Result<()> {
        use crate::{BaseHead, history::PrincipalRevocationCheckpoint, sections::TxBatch};
        use rtdb_history::admission::{AdmittedSchemas, SchemaAdmitted};
        use rtdb_value::schema::Schema;

        let inventory = base_inventory();
        let current = AdmittedSchemas::default().admissions(&inventory)?.unwrap();
        let head = DbHead::genesis([1; 16]).admit_schemas(current.clone(), &inventory)?;
        let snapshots = BaseHead.checkpoint(&head, &inventory)?;
        assert!(snapshots.section(TxBatch::NAME).is_none());
        assert!(snapshots.section(PrincipalRevocationCheckpoint::NAME).is_none());

        let reopened = BaseHead.open(&snapshots, &inventory, Version(0))?;
        assert_eq!(reopened.admitted_schemas(), head.admitted_schemas());
        assert!(reopened.admitted_schemas().schemas().any(|entry| entry == (TxBatch::NAME, TxBatch::ID)));
        assert!(reopened.admitted_schemas().schemas().all(|(family, _)| family != PrincipalRevocationCheckpoint::NAME));
        assert_eq!(reopened.admit_schemas(current, &inventory)?.admitted_schemas(), reopened.admitted_schemas());

        let mut other = TxBatch::ID;
        other.0[0] ^= 1;
        let error = reopened.admit_schemas(SchemaAdmitted::from_single(TxBatch::NAME, other), &inventory).err().unwrap();
        assert!(error.is(&Kind::Unsupported(UnsupportedKind::BehindSchema)));
        Ok(())
    }

    #[test]
    fn structural_epochs_survive_a_checkpoint_and_restores_advance_every_epoch() -> Result<()> {
        use crate::{BaseHead, history::{DomainAdvance, DomainEpoch, RestoreRecord, StructuralEpochHistory, StructuralMask}};
        use rtdb_value::{coord::{Cut as Basis, TimedCut}, domain::{DomainBucket, DomainName}, schema::Schema, timestamp::Timestamp};

        let inventory = base_inventory();
        let cut = |position: u64| TimedCut { basis: Basis::new([1; 16], position), system_time: Timestamp(position as i64 * 10) };
        let (grants, control) = (DomainName::new("grants")?, DomainName::new("control")?);
        let fresh = DbHead::genesis([1; 16]);
        assert!(BaseHead.checkpoint(&fresh, &inventory)?.section(StructuralEpochHistory::NAME).is_none());
        let alice = DomainBucket::of_row(b"alice");
        let head = fresh
            .advance(cut(1))?.with_structural_change(StructuralMask::CATALOG_ONLY)
            .advance(cut(2))?.with_structural_change(StructuralMask::domain(grants.clone(), DomainAdvance::bucket(alice))
                .union(&StructuralMask::domain(control.clone(), DomainAdvance::Whole)))
            .advance(cut(3))?.with_structural_change(StructuralMask::default());
        let epochs = head.index().structural_epochs().clone();
        let domain = |epochs: &crate::history::StructuralEpochs, name: &DomainName| epochs.domain(name).cloned();
        assert_eq!(epochs.catalog, 1);
        assert_eq!(domain(&epochs, &control), Some(DomainEpoch::Whole(1)));
        assert_eq!(domain(&epochs, &grants).and_then(|epoch| epoch.bucket(alice)), Some(1));

        let reopened = BaseHead.open(&BaseHead.checkpoint(&head, &inventory)?, &inventory, Version(0))?;
        assert_eq!(reopened.index().structural_epochs(), &epochs);
        assert_eq!(reopened.index().structural_epochs_at(Version(1))?.catalog, 1);
        assert_eq!(domain(&reopened.index().structural_epochs_at(Version(1))?, &control), None, "declared from its first change");

        let restored = reopened.restored(RestoreRecord {
            position: 1, cap: Timestamp(10), marker_commit: Some(Timestamp(100)), at: 4, through: 3, root: [9; 32],
            kept: None, scope_change: None, previous_marker: None,
        })?.advance(cut(4))?;
        let after = restored.index().structural_epochs().clone();
        assert_eq!((after.catalog, after.erasure), (2, 1));
        assert_eq!(domain(&after, &control), Some(DomainEpoch::Whole(2)));
        assert_eq!(domain(&after, &grants).and_then(|epoch| epoch.bucket(alice)), Some(2));
        assert_eq!(restored.index().structural_epochs_at(Version(3))?, epochs);

        use crate::history::EpochExpectation;
        let erasure = EpochExpectation::new(None, Some(0), Vec::new()).unwrap();
        let catalog = EpochExpectation::new(Some(0), None, Vec::new()).unwrap();
        let child = DbHead::genesis([2; 16]).with_ancestors([1; 16], 3, &head);
        let check = |head: &DbHead, expected: &EpochExpectation| {
            head.index().structural_epoch_view().check_at(head.index().cut().basis.version(), expected)
        };
        assert_eq!(check(&head, &erasure).unwrap().unwrap().erasure, Some(head.index().structural_epochs().erasure));
        let Err(crate::history::EpochRefusal::Refused(refusal)) = check(&child, &erasure) else {
            panic!("an erasure expectation on a database with ancestors is refused")
        };
        assert_eq!(refusal.code, rtdb_value::errors::STRUCTURAL_EPOCHS_ANCESTRY);
        let observed = check(&child, &catalog).unwrap_or_else(|refusal| panic!("{refusal:?}")).unwrap();
        assert_eq!(observed.erasure, None, "a database with ancestors observes no erasure epoch");
        Ok(())
    }

    #[test]
    fn retired_founder_revision_schema_is_refused() {
        use rtdb_history::admission::{AdmittedSchemas, SchemaAdmitted};
        use rtdb_value::schema::SchemaId;

        let family = "rtdb.fold.FounderRevisionFloor";
        let inventory = base_inventory();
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
        let installed = head.catalog().with_head_image_with(&head.meta, &crate::BaseHead, &base_inventory())?;
        assert_eq!(base.top_digest(rtdb_value::coord::Lsn(0))?, installed.top_digest(rtdb_value::coord::Lsn(0))?);

        let placed = crate::history::test_admission::admit_retired_family(&head.meta)?;
        let kind = Kind::Unsupported(UnsupportedKind::BehindSchema);
        assert!(catalogs.checkpoint(head.catalog(), &placed).err().unwrap().is(&kind));
        let codec: &dyn HeadExtension = &crate::BaseHead;
        let mut inventory = codec.inventory()?;
        crate::history::test_admission::register_retired_family(&mut inventory)?;
        let refusal = head.catalog().with_head_image_with(&placed, codec, &inventory).err().unwrap();
        assert_eq!(refusal.code, rtdb_erase_ledger::errors::FORMAT_UNSUPPORTED);
        Ok(())
    }

    #[test]
    fn catalog_checkpoint_refuses_placed_admission_even_with_an_interpreter() -> Result<()> {
        use rtdb_history::admission::SchemaInventory;

        struct SelectedHead;
        impl HeadExtension for SelectedHead {
            fn inventory(&self) -> Result<SchemaInventory> {
                let mut inventory = base_inventory();
                crate::history::test_admission::register_retired_family(&mut inventory)?;
                Ok(inventory)
            }

            fn open(&self, snapshots: &rtdb_history::Entry, inventory: &SchemaInventory, frontier: Version) -> Result<DbHead> {
                crate::BaseHead.open(snapshots, inventory, frontier)
            }

            fn checkpoint(&self, head: &DbHead, inventory: &SchemaInventory) -> Result<rtdb_history::Entry> {
                crate::BaseHead.checkpoint(head, inventory)
            }
        }

        let mut catalogs = catalogs();
        catalogs.head_extension = &SelectedHead;
        let head = empty(Uuid::from_u128(42), &catalogs);
        let aligned = catalogs.checkpoint(head.catalog(), &head.meta)?;
        assert!(!catalogs.open_image(&aligned)?.unwrap().placed());

        let admitted = crate::history::test_admission::admit_retired_family(&head.meta)?;
        let refusal = catalogs.checkpoint(head.catalog(), &admitted).err().unwrap();
        assert_eq!(refusal.code, rtdb_erase_ledger::errors::FORMAT_UNSUPPORTED);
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
        let opened = AdmittedSchemas::default().admissions(&base_inventory()).unwrap().unwrap();
        let admitted = opened.schemas().map(|(family, id)| (family.to_owned(), serde_json::Value::String(hex_bytes(&id.0))));
        assert_eq!(&admitted.collect::<serde_json::Map<_, _>>(), pinned);
    }

    #[test]
    fn transaction_batch_admission_does_not_wait_for_placement() {
        use crate::sections::TxBatch;
        use rtdb_history::admission::AdmittedSchemas;
        use rtdb_value::schema::Schema;

        let inventory = base_inventory();
        let empty = AdmittedSchemas::default();
        let opened = empty.apply(empty.admissions(&inventory).unwrap().unwrap(), &inventory).unwrap();
        assert!(opened.schemas().any(|entry| entry == (TxBatch::NAME, TxBatch::ID)));
        assert!(!crate::catalog::placed(opened.schemas()));
        let lazy = opened.lazy_admissions_for(&inventory, |_| true).unwrap().unwrap();
        assert!(!crate::catalog::placed(lazy.schemas()));
        assert!(!lazy.schemas().any(|(family, _)| family == TxBatch::NAME));
    }

    const PARENT: Uuid = Uuid::from_u128(1);
    const CHILD: Uuid = Uuid::from_u128(2);
    const GROUP: [u8; 16] = [5; 16];


    fn catalogs() -> Catalogs {
        let memory = MemoryBudget::new(64 << 20);
        let store = rtdb_unit_store::memory::writer();
        Catalogs {
            head_extension: &crate::BaseHead,
            monotonic: rtdb_effects::system::monotonic(),
            erase_reader: Arc::new(rtdb_erase_ledger::erase_ledger::ErasureReader::new(Arc::clone(&store), "test".into(), CHILD, None)),
            store, cache: PageCache::new(memory.scope_with_limit(1 << 20)), head_memory: Arc::clone(&memory), memory,
            fold_meta_limits: HeadLimits::default(), lineage_keys: rtdb_keys::memory::lineage_keys(),
            successors: Arc::new(NoneFollowed),
        }
    }

    struct NoneFollowed;

    impl FollowedSuccessors for NoneFollowed {
        fn of(&self, _: &DbHead) -> Arc<dyn rtdb_catalog::Successors> { Arc::new(rtdb_catalog::NoSuccessors) }
    }

    fn table() -> TableRef { TableRef::new("public", "docs") }

    fn parent_meta() -> DbHead {
        let cut = |position, time| Cut { basis: Basis::new(*PARENT.as_bytes(), position), system_time: Timestamp(time) };
        let define = |generation| BranchTable { generation, ..BranchTable::default() };
        let inventory = base_inventory();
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
        pin_catalog(catalogs, meta, root_lsn, &empty, &empty).await
    }

    async fn pin_catalog(catalogs: &Catalogs, meta: &DbHead, root_lsn: Lsn, catalog: &BoundedCatalog, before: &BoundedCatalog) -> ForkPin {
        let (root, sealed) = write_root(&catalogs.checkpoint(catalog, meta).unwrap(), before, root_lsn, &catalogs.store).await.unwrap();
        let publish = RootPublish {
            frontier: meta.head().basis.version(),
            through: root_lsn,
            root: root.digest,
            chain: [0; 32],
            fold: sealed.fold_digest(root_lsn).unwrap(),
            t_through: meta.head().system_time,
            reader_lease_floor: Timestamp::MIN,
            writer_history_floor: 0,
        };
        let through = logkeeper_contract::Lsn(root_lsn.0);
        let image = crate::durable_roots::tests::births::certified_image(
            PARENT, crate::durable_roots::RootRef {
                history: Default::default(),
                root_publish: publish, through, last_masking: logkeeper_contract::Lsn(0), depth: meta.fork_depth(),
                owed: Vec::new(),
            },
        ).await;
        let bytes = image.object().encode().unwrap();
        crate::durable_roots::root_object(PARENT, through, 1, root.digest, &bytes).unwrap()
            .write(catalogs.store.as_ref(), bytes).await.unwrap();
        rtdb_reclaim_ledger::collection::CollectionRecords::new(catalogs.store.as_ref())
            .write_root_register(PARENT, 1, [(root_lsn.0, root.digest)], None).await.unwrap();
        ForkPin { root_lsn, root: root.digest, cap: None, exact: None }
    }

    async fn open_pinned_fork(pin: ForkPin, catalogs: &Catalogs) -> Result<HeadState> {
        let registered = RegisteredRetainedRoot::require(
            catalogs.store.as_ref(), PARENT, logkeeper_contract::Lsn(pin.root_lsn.0), pin.root,
        ).await?;
        open_fork(CHILD, registered, pin.cap, pin.exact, None, Timestamp(900), catalogs).await.map(|(head, _)| head)
    }

    #[tokio::test]
    async fn a_single_stream_birth_inherits_versions_above_its_pinned_lsn() {
        let catalogs = catalogs();
        let parent = parent_meta();
        let pin = pinned_at(&catalogs, &parent, Lsn(1)).await;
        let child = open_pinned_fork(pin, &catalogs).await.unwrap();
        assert_eq!((child.meta.head().basis.version(), child.catalog().at()), (Version(2), Version(2)),
            "a read at the head takes in the rows above the log position");
        assert_eq!(child.meta.inherited_birth_version(), Some(Version(2)));
        assert_eq!(child.meta.table(&table()).map(|definition| definition.generation), Some(2));
    }

    #[tokio::test]
    async fn a_single_stream_fork_keeps_wakeups_at_its_inherited_version() {
        use rtdb_row_deadlines::{DeadlineStore, RowDeadlineIndex};
        use rtdb_log::deadline::RowDeadlineRoots;
        use rtdb_store::register::Db;
        use rtdb_typed::{model::TableName, submit::wakeup_lane::WakeupInterest};

        let catalogs = catalogs();
        let pin = pinned_at(&catalogs, &parent_meta(), Lsn(1)).await;
        let fork = open_pinned_fork(pin, &catalogs).await.unwrap();
        let objects = DeadlineStore::in_memory();
        let source = RowDeadlineIndex::new(&objects, &catalogs.memory, "cell", Db(PARENT));
        let target = RowDeadlineIndex::new(&objects, &catalogs.memory, "cell", Db(CHILD));
        let id = Uuid::from_u128(3);
        let interest = WakeupInterest::new(id, TableName::new("app", "docs").unwrap(), None, None).unwrap();
        let roots = source.stage_wakeup_enroll(RowDeadlineRoots::default(), [1; 32], interest, Version(2)).await.unwrap();
        let roots = source.record_wakeup_cut(roots, Version(2)).await.unwrap();

        let version = fork.meta.inherited_birth_version().unwrap();
        let inherited = target.stage_fork_wakeups(&source.inherited(roots, version, version).await.unwrap(), [2; 32]).await.unwrap();
        assert!(target.wakeup_enrollment(inherited, id).await.unwrap().is_some());
        assert!(target.wakeup_cut(inherited, Version(1)).await.unwrap().is_none());
        assert_eq!(target.wakeup_cut(inherited, Version(2)).await.unwrap().unwrap().0, Version(2));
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
        let image = catalogs.checkpoint(head.catalog(), &head.meta).unwrap();
        // The child's own log reaches the parent's position later, and a root of its own is named there then.
        let (root, _) = write_root(&image, head.catalog(), Lsn(0), &catalogs.store).await.unwrap();
        assert_ne!(root.name, root_name(database_id(CHILD), pin.root_lsn));
        let projected = |position| ColdRoot::Fork(ForkRoot {
            parent: PARENT, at: pin.root_lsn.0, frontier: parent.head().basis.version(), root: pin.root, cut: ForkCut::Exact { position, time, cap: Some(time), valid_time: None },
            depth: 1, window: parent.readable_window(), birth_time, terms: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32])),
            filtered: None,
            shared: Some(CappedFork { owner: CHILD, digest: root.digest, time }),
            owed: Vec::new(), custody_edep: None, witnessed_floor: Some(Timestamp(1234)),
        });
        let decode = |root: ColdRoot| match ColdRoot::decode(&root.encode().unwrap()).unwrap() {
            ColdRoot::Fork(fork) => fork,
            _ => panic!("the projected root must decode as a fork"),
        };

        let reopened = open_projected_birth(CHILD, &decode(projected(2)), &catalogs).await.unwrap();
        assert_eq!(reopened.meta.inherited_birth_version(), Some(Version(2)));
        assert_eq!(reopened.meta.witnessed_lo(), Some(Timestamp(1234)),
            "a projected fork inherits the monotone witnessed floor so expiry never reverses");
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
        use rtdb_catalog::{PublishRecord, TableCatalog, proto::publication, publish::Publication, sealed_under};
        use rtdb_blob::key::ObjectKey;
        use rtdb_fold_core::temporal::time_map::{BATCH_LABELS, BATCH_POS, BATCH_T, batch_iid, batches_columns, batches_table};
        use rtdb_format::{event::{StoredEvent, StoredOperation}, ipc::pages::ARROW_FILE, metadata::MetadataBuilder, page_directory::PageDirectory, table_keys::TrieKey};
        use rtdb_value::{logical::TimeUnit, object::PhysicalObjectName, ordered::StructFields, time::{EventPosition, Interval}, value::Value};

        let catalogs = catalogs();
        let parent = parent_meta().advance(Cut { basis: Basis::new(*PARENT.as_bytes(), 3), system_time: Timestamp(200) }).unwrap();
        let registry = TableCatalog::default().with_system_tables().unwrap();
        let table_oid = registry.entry(&batches_table()).unwrap().oid;
        let before = BoundedCatalog::empty(database_id(PARENT), registry, catalogs.store.clone(), catalogs.lineage_keys.object_names().clone(), Arc::clone(&catalogs.cache));
        let events = [(1, 100), (2, 200)].map(|(version, time)| StoredEvent {
            admission: None,
            position: Some(EventPosition { transaction: TxId(version as i64), ordinal: 0 }),
            origin: None, entity_key: None, iid: batch_iid(version), system_from: Timestamp(time), commit_position: 0,
            valid_time: Interval::ALL, recency: None,
            operation: StoredOperation::Put(StructFields::from([
                (BATCH_POS.into(), Value::U64(version)),
                (BATCH_T.into(), Value::instant(time, TimeUnit::Microsecond, "UTC")),
                (BATCH_LABELS.into(), Value::Set(Vec::new())),
            ])),
        });
        let events = rtdb_format::batch::copy_event_batch_with_recency(&events, Some(batches_columns()), None, false).unwrap();
        let data = rtdb_format::ipc::write_file(events.schema_ref(), std::slice::from_ref(&events), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        let mut metadata = MetadataBuilder::new(false, false, catalogs.lineage_keys.stats_seed());
        metadata.write_leaf(&events).unwrap();
        let (metadata, statistics) = metadata.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
        let directory = PageDirectory::capture_bytes(&data, &catalogs.memory).unwrap();
        let metadata = metadata.with_page_directory(&directory).unwrap().write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        let producer: PhysicalObjectName = "~objects/00000000000040008000000000000001/00".parse().unwrap();
        let put = async |sequence, bytes: Vec<u8>| {
            let name = PhysicalObjectName { sequence, ..producer };
            let unit = UnitName::new(ObjectKey::new(name.to_string()).unwrap()).unwrap();
            let stored = catalogs.store.put_unit(&unit, &ARROW_FILE, bytes.into()).await.unwrap();
            let reference = ObjectRef { name: name.history_name(), digest: stored.sha256 };
            let location = publication::PhysicalObject {
                name: Some(reference.name.into()), sha256: Some(stored.sha256.to_vec()), length: Some(stored.length), version: None,
                sealed: sealed_under(stored.sealed.map(|sealed| (sealed.seal, sealed.pages))),
            };
            (reference, location)
        };
        let (output, data) = put(1, data).await;
        let (_, metadata) = put(2, metadata).await;
        let publication = Publication {
            table_oid, base: Lsn(0), inputs: Vec::new(), tail: Some((Version(0), Version(2))), outputs: vec![output],
            absorbs_erase: None, horizon: None,
        };
        let descriptor = publication::File {
            data: Some(data), metadata: Some(metadata), trie_key: Some(TrieKey::l0(Version(2)).unwrap().to_string()),
            summary: Some(publication::Summary { metadata: Some(statistics), ..Default::default() }), ..Default::default()
        };
        let record = PublishRecord::fixture(&publication, vec![descriptor]).unwrap();
        let catalog = before.step(Version(3), &CatalogEvent::Publish(record)).unwrap();
        let pin = ForkPin { exact: Some((Version(1), Timestamp(100))), ..pin_catalog(&catalogs, &parent, Lsn(3), &catalog, &before).await };
        assert_eq!(pin.root_lsn, Lsn(3));
        let child = open_pinned_fork(pin, &catalogs).await.unwrap();
        assert_eq!(child.meta.table(&table()).map(|definition| definition.generation), Some(1));
        let wrong_time = ForkPin { exact: Some((Version(1), Timestamp(200))), ..pin };
        assert_eq!(open_pinned_fork(wrong_time, &catalogs).await.unwrap_err().code, crate::errors::FORK_PAST_ROOT);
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
        struct FutureHead;
        impl HeadExtension for FutureHead {
            fn inventory(&self) -> Result<SchemaInventory> {
                let mut inventory = base_inventory();
                inventory.add::<FutureFamily>()?;
                Ok(inventory)
            }

            fn open(&self, snapshots: &rtdb_history::Entry, inventory: &SchemaInventory, frontier: Version) -> Result<DbHead> {
                crate::BaseHead.open(snapshots, inventory, frontier)
            }

            fn checkpoint(&self, head: &DbHead, inventory: &SchemaInventory) -> Result<rtdb_history::Entry> {
                crate::BaseHead.checkpoint(head, inventory)
            }
        }

        let catalogs = catalogs();
        let at_build = parent_meta();
        let head = open_pinned_fork(pinned(&catalogs, &at_build).await, &catalogs).await.unwrap();
        assert_eq!(head.meta.admitted_schemas(), at_build.admitted_schemas());

        let future = SchemaAdmitted::from_single(FutureFamily::NAME, FutureFamily::ID);
        let reader = self::catalogs();
        let writer = Catalogs { head_extension: &FutureHead, ..reader.clone() };
        let above = parent_meta().admit_schemas(future, &writer.schemas().unwrap()).unwrap();
        let pin = pinned(&writer, &above).await;
        let child = open_pinned_fork(pin, &writer).await.unwrap();
        assert_eq!(child.meta.admitted_schemas(), above.admitted_schemas());
        let refusal = open_pinned_fork(pin, &reader).await.unwrap_err();
        assert!(refusal.is(&Kind::Unsupported(UnsupportedKind::BehindSchema)), "{refusal:?}");
    }

    #[tokio::test]
    async fn a_fork_child_inherits_its_parents_census_register_from_the_pinned_root() {
        use rtdb_value::census::{CensusGroup, CensusRegister};

        let catalogs = catalogs();
        let register = CensusRegister::new(3, vec![CensusGroup { name: "rows".into(), table: rtdb_value::id::TableRef::new("app", "rows"), selector: rtdb_value::place::Selector::Family(vec![1]) }]).unwrap();
        let parent = parent_meta().with_census_register(register.clone());
        let head = open_pinned_fork(pinned(&catalogs, &parent).await, &catalogs).await.unwrap();
        assert_eq!(head.meta.census_register(), &register);
        assert_eq!(head.meta.census_register().digest(), register.digest());
        assert_eq!(head.meta.census_fold().moment_time(), Timestamp(900));
    }

    /// Two heads of one log stand on one published root: an attempt that was never published, and the writer after it. (Unrun.)
    #[tokio::test]
    async fn a_root_goes_past_the_pages_of_an_attempt_that_was_never_published() {
        use crate::history::StructuralMask;

        let catalogs = Catalogs { store: rtdb_unit_store::memory::writer_for(PARENT), ..catalogs() };
        let before = BoundedCatalog::empty(
            database_id(PARENT), Default::default(), Arc::clone(&catalogs.store),
            catalogs.lineage_keys.object_names().clone(), Arc::clone(&catalogs.cache),
        );
        let given_up = catalogs.checkpoint(&before, &parent_meta()).unwrap();
        let meta = parent_meta().with_structural_change(StructuralMask::ERASURE_ONLY);
        let image = catalogs.checkpoint(&before, &meta).unwrap();
        let children = |image: &BoundedCatalog| {
            let mut objects = image.write_delta(&before, Lsn(7)).unwrap().objects().unwrap();
            objects.pop();
            objects
        };
        assert!(children(&given_up).iter().any(|(key, bytes)| children(&image).iter().any(|(name, other)| name == key && other != bytes)),
            "the two heads give one page number to different bytes");

        let (old, stale) = write_root(&given_up, &before, Lsn(7), &catalogs.store).await.unwrap();
        let (root, written) = write_root(&image, &before, Lsn(7), &catalogs.store).await.unwrap();
        assert!(written.next_page() >= stale.next_page() + (image.next_page() - before.next_page()));
        for (root, meta) in [(old, parent_meta()), (root, meta)] {
            let opened = BoundedCatalog::install(
                root, Arc::clone(&catalogs.store), catalogs.lineage_keys.object_names().clone(), Arc::clone(&catalogs.cache),
                catalogs.head_extension,
            ).await.unwrap();
            let head = catalogs.open_image(&opened).unwrap().unwrap();
            assert_eq!(head.index().structural_epochs(), meta.index().structural_epochs(), "each root reads its own pages");
        }
    }

    #[tokio::test]
    async fn a_root_goes_past_a_page_name_that_holds_other_bytes_and_a_published_one_does_not() {
        let catalogs = Catalogs { store: rtdb_unit_store::memory::writer_for(PARENT), ..catalogs() };
        let before = BoundedCatalog::empty(
            database_id(PARENT), Default::default(), Arc::clone(&catalogs.store),
            catalogs.lineage_keys.object_names().clone(), Arc::clone(&catalogs.cache),
        );
        let registry = rtdb_catalog::TableCatalog::default().with_entries_for([table()]).unwrap();
        let image = catalogs.checkpoint(&before.with_table_catalog(Arc::new(registry)).unwrap(), &parent_meta()).unwrap();
        let delta = image.write_delta(&before, Lsn(7)).unwrap();
        let mut objects = delta.objects().unwrap();
        assert!(objects.len() >= 2);
        let (key, bytes) = objects.remove(0);
        let mut other = bytes.to_vec();
        other[0] ^= 1;
        catalogs.store.put_unit(&UnitName::new(key).unwrap(), &FIXED, other.into()).await.unwrap();
        let publish = RootPublish {
            frontier: Version(7), through: Lsn(7), root: delta.root().unwrap().digest, chain: [2; 32], fold: image.fold_digest(Lsn(7)).unwrap(),
            t_through: Timestamp(7), reader_lease_floor: Timestamp(0), writer_history_floor: 0,
        };
        let refused = rewrite_root(&image, &before, &publish, &catalogs.store).await.unwrap_err();
        assert_eq!(refused.code, rtdb_blob::error::IMMUTABLE_OBJECT_CONFLICT, "a published root has no other names");
        let (_, written) = write_root(&image, &before, Lsn(7), &catalogs.store).await.unwrap();
        assert!(written.next_page() > image.next_page());
    }

    /// What no reader opens is refused before a page of it is stored.
    #[tokio::test]
    async fn a_root_that_no_reader_opens_is_not_stored() {
        struct ClosedHead;
        impl HeadExtension for ClosedHead {
            fn inventory(&self) -> Result<rtdb_history::admission::SchemaInventory> { Ok(base_inventory()) }

            fn open(&self, _: &rtdb_history::Entry, _: &rtdb_history::admission::SchemaInventory, _: Version) -> Result<DbHead> {
                Err(Anomaly::from_code(crate::errors::RESERVATION_INVALID, "This section is over its byte budget"))
            }

            fn checkpoint(&self, head: &DbHead, inventory: &rtdb_history::admission::SchemaInventory) -> Result<rtdb_history::Entry> {
                crate::BaseHead.checkpoint(head, inventory)
            }
        }

        let catalogs = Catalogs { head_extension: &ClosedHead, store: rtdb_unit_store::memory::writer_for(PARENT), ..catalogs() };
        let before = BoundedCatalog::empty(
            database_id(PARENT), Default::default(), Arc::clone(&catalogs.store),
            catalogs.lineage_keys.object_names().clone(), Arc::clone(&catalogs.cache),
        );
        let image = catalogs.checkpoint(&before, &parent_meta()).unwrap();
        let refused = write_root(&image, &before, Lsn(7), &catalogs.store).await.unwrap_err();
        assert_eq!(refused.code, crate::errors::RESERVATION_INVALID);
        let headless = write_root(&before, &before, Lsn(7), &catalogs.store).await.unwrap_err();
        assert_eq!(headless.code, crate::errors::CORRUPT_PAGE);
        let open = Catalogs { head_extension: &crate::BaseHead, ..catalogs };
        let image = open.checkpoint(&before, &parent_meta()).unwrap();
        write_root(&image, &before, Lsn(7), &open.store).await.unwrap();
    }

    #[tokio::test]
    async fn an_opened_root_is_charged_to_the_node_until_its_last_head_ends() {
        let catalogs = Catalogs { store: rtdb_unit_store::memory::writer_for(PARENT), ..catalogs() };
        let pin = pinned(&catalogs, &parent_meta()).await;
        let object = ObjectRef { name: root_name(database_id(PARENT), pin.root_lsn), digest: pin.root };
        let node = MemoryBudget::new(64 << 20);
        for cache in [PageCache::new(MemoryBudget::new(1 << 20)), Arc::clone(&catalogs.cache)] {
            let charged = Catalogs { head_memory: Arc::clone(&node), cache, ..catalogs.clone() };
            // The second opening finds the image in the cache.
            for _ in 0..2 {
                let opened = charged.install(object).await.unwrap();
                let held = node.used_bytes();
                assert!(held > 0);
                let derived = opened.clone();
                drop(opened);
                assert_eq!(node.used_bytes(), held);
                drop(derived);
                assert_eq!(node.used_bytes(), 0);

                let small = Catalogs { head_memory: MemoryBudget::new(held - 1), ..charged.clone() };
                let refused = small.install(object).await.unwrap_err();
                assert_eq!(refused.code, rtdb_budget::errors::MEMORY_BUDGET_EXCEEDED);
                assert_eq!(refused.category(), AnomalyCategory::Busy);
                assert_eq!(small.head_memory.used_bytes(), 0);
            }
        }
    }

    #[test]
    fn a_root_holds_no_page_that_a_provider_does_not_give_back_whole() {
        const { assert!(ROOT_PAGE_BYTES < rtdb_blob::WHOLE_OBJECT_BYTES) };
        assert!(require_whole_reads([], 8).is_ok());
        assert!(require_whole_reads([3, 8, 1], 8).is_ok());
        assert_eq!(page_limit::beyond(&[9, usize::MAX, 10, 8], 8), Some(usize::MAX));
        assert_eq!(page_limit::beyond(&[usize::MAX], usize::MAX), None);
        for pages in [[9, 1], [1, 9]] {
            assert_eq!(require_whole_reads(pages, 8).unwrap_err().code, crate::errors::ROOT_PAGE_UNREADABLE);
        }
    }

    /// The salt of a stored page makes no second root: only the root that the log names is written again.
    #[tokio::test]
    async fn a_published_root_is_written_again_only_as_itself() {
        let catalogs = Catalogs { store: rtdb_unit_store::memory::writer_for(PARENT), ..catalogs() };
        let before = BoundedCatalog::empty(
            database_id(PARENT), Default::default(), Arc::clone(&catalogs.store),
            catalogs.lineage_keys.object_names().clone(), Arc::clone(&catalogs.cache),
        );
        let image = catalogs.checkpoint(&before, &parent_meta()).unwrap();
        let (root, sealed) = write_root(&image, &before, Lsn(7), &catalogs.store).await.unwrap();
        let publish = RootPublish {
            frontier: Version(7), through: Lsn(7), root: root.digest, chain: [2; 32], fold: sealed.fold_digest(Lsn(7)).unwrap(),
            t_through: Timestamp(7), reader_lease_floor: Timestamp(0), writer_history_floor: 0,
        };
        let (again, _) = rewrite_root(&sealed, &before, &publish, &catalogs.store).await.unwrap().unwrap();
        assert_eq!(again, root);
        let other = RootPublish { root: [9; 32], ..publish };
        assert!(rewrite_root(&sealed, &before, &other, &catalogs.store).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn a_top_only_publication_can_pass_every_observed_closed_top() {
        use rtdb_unit_store::retirement::RetirementProbe;
        let catalogs = Catalogs { store: rtdb_unit_store::memory::writer_for(PARENT), ..catalogs() };
        let before = BoundedCatalog::empty(
            database_id(PARENT), Default::default(), Arc::clone(&catalogs.store),
            catalogs.lineage_keys.object_names().clone(), Arc::clone(&catalogs.cache),
        );
        let image = catalogs.checkpoint(&before, &parent_meta()).unwrap();
        let (_, sealed) = write_root(&image, &before, Lsn(7), &catalogs.store).await.unwrap();
        for offset in 0..11 {
            let orphan = sealed.with_shifted_fresh_pages(sealed.next_page(), offset).unwrap();
            let delta = orphan.write_delta(&sealed, Lsn(8)).unwrap();
            let names = delta.objects().unwrap();
            assert_eq!(names.len(), 1);
            let probe = RetirementProbe::begin(&catalogs.store, &names[0].0).await.unwrap();
            assert!(probe.close(&catalogs.store).await.unwrap());
        }
        // Only a root written under the same salt can meet a closed top: any other has another digest, so another name.
        let (root, moved) = write_salted(&sealed, &sealed, Lsn(8), &catalogs.store).await.unwrap();
        assert_eq!(moved.next_page(), sealed.next_page() + 11);
        assert_eq!(moved.top_digest(Lsn(8)).unwrap(), root.digest);
    }

    #[tokio::test]
    async fn replacement_can_fill_the_namespace_but_cannot_reuse_a_prepared_interval() {
        use rtdb_unit_store::retirement::RetirementProbe;
        let catalogs = Catalogs { store: rtdb_unit_store::memory::writer_for(PARENT), ..catalogs() };
        let before = BoundedCatalog::empty(
            database_id(PARENT), Default::default(), Arc::clone(&catalogs.store),
            catalogs.lineage_keys.object_names().clone(), Arc::clone(&catalogs.cache),
        );
        let registry = rtdb_catalog::TableCatalog::default().with_entries_for([table()]).unwrap();
        let image = catalogs.checkpoint(&before.with_table_catalog(Arc::new(registry)).unwrap(), &parent_meta()).unwrap();
        let width = image.next_page() - before.next_page();
        assert!(width > 0);
        let full = 1u64 << 62;
        let advance = full - image.next_page() - width;
        let since = before.with_shifted_fresh_pages(before.next_page(), advance).unwrap();
        let ready = image.with_shifted_fresh_pages(before.next_page(), advance).unwrap();
        let names = ready.write_delta(&since, Lsn(7)).unwrap().objects().unwrap();
        let probe = RetirementProbe::begin(&catalogs.store, &names[0].0).await.unwrap();
        assert!(probe.close(&catalogs.store).await.unwrap());
        let (_, last) = write_root(&ready, &since, Lsn(7), &catalogs.store).await.unwrap();
        assert_eq!(last.next_page(), full);
        let refused = write_root(&ready, &since, Lsn(7), &catalogs.store).await.unwrap_err();
        assert_eq!(refused.code, crate::errors::PAGE_NUMBERS);
    }

    /// Unrun. The bytes of an abandoned attempt arrived after its keyring was retired, so its page numbers hold pages that
    /// nobody opens.
    #[tokio::test]
    async fn write_root_passes_pages_that_no_key_opens() {
        use rtdb_unit_store::{memory::WRITER_LINEAGE, publication::UploadTag};
        use rtdb_value::coord::WriterEpoch;

        let leaf = rtdb_blob::memory::MemoryBlobStore::content_tagged("unreadable-pages");
        let base = rtdb_unit_store::memory::units_of(&leaf, rtdb_keys::memory::boot_clock_keyrings()).confined_to(WRITER_LINEAGE);
        let publication = || base.publication(UploadTag::writer(base.store(), PARENT, WriterEpoch::GENESIS));
        let (abandoned, late) = publication();
        let (_keys, store) = publication();
        let catalogs = Catalogs { store: Arc::clone(&store), ..catalogs() };
        let before = BoundedCatalog::empty(
            database_id(PARENT), rtdb_catalog::TableCatalog::default(), Arc::clone(&store),
            catalogs.lineage_keys.object_names().clone(), Arc::clone(&catalogs.cache),
        );
        let registry = rtdb_catalog::TableCatalog::default().with_entries_for([table()]).unwrap();
        let image = catalogs.checkpoint(&before.with_table_catalog(Arc::new(registry)).unwrap(), &parent_meta()).unwrap();
        let through = Lsn(7);
        for (key, bytes) in image.write_delta(&before, through).unwrap().objects().unwrap() {
            late.put_unit(&UnitName::new(key).unwrap(), &FIXED, bytes).await.unwrap();
        }
        store.keys().retire(abandoned.ring().unwrap()).await.unwrap();

        let (_, written) = write_root(&image, &before, through, &store).await.unwrap();
        assert!(written.next_page() > image.next_page());
    }

    #[tokio::test]
    async fn write_root_rebases_fresh_pages_past_settled_uncommitted_orphan_pages() {
        use rtdb_blob::{StorageRoot, memory::MemoryBlobStore};
        use rtdb_unit_store::{
            memory::WRITER_LINEAGE,
            publication::UploadTag,
            retirement::{ObjectRetirement, RetirementProbe},
        };
        use rtdb_value::coord::WriterEpoch;

        let leaf = MemoryBlobStore::content_tagged("rebased-root");
        let (_, deletion) = leaf.open_with_retirement(&StorageRoot::root()).unwrap();
        let retirement = ObjectRetirement::new(Arc::new(deletion));
        let base_store = rtdb_unit_store::memory::units_of(&leaf, rtdb_keys::memory::boot_clock_keyrings())
            .confined_to(WRITER_LINEAGE);
        let (_keys, store) = base_store.publication(UploadTag::writer(base_store.store(), PARENT, WriterEpoch::GENESIS));
        let catalogs = Catalogs { store: Arc::clone(&store), ..catalogs() };

        let before = BoundedCatalog::empty(
            database_id(PARENT),
            rtdb_catalog::TableCatalog::default(),
            Arc::clone(&store),
            catalogs.lineage_keys.object_names().clone(),
            Arc::clone(&catalogs.cache),
        );
        let parent = parent_meta();
        let registry = rtdb_catalog::TableCatalog::default().with_entries_for([table()]).unwrap();
        let unshifted_head = before.with_table_catalog(Arc::new(registry)).unwrap();
        let image = catalogs.checkpoint(&unshifted_head, &parent).unwrap();
        let through = Lsn(7);

        // Simulate an earlier uncommitted flush whose fresh pages (including the top page)
        // were subsequently retired to permanent `Admission::Settled` tombstones.
        let initial_delta = image.write_delta(&before, through).unwrap();
        let initial_objects = initial_delta.objects().unwrap();
        assert!(initial_objects.len() >= 2, "expected non-top pages and top page");
        for (key, bytes) in &initial_objects {
            store.put_unit(&UnitName::new(key.clone()).unwrap(), &FIXED, bytes.clone()).await.unwrap();
            let probe = RetirementProbe::begin(&store, key).await.unwrap();
            assert!(probe.close(&store).await.unwrap());
            retirement.retire(&store, key).await.unwrap();
        }

        // A later preparation from the same base reserved a higher ordinal
        // without ever sending its bytes. The entire interval is unavailable.
        let reserved = image.next_page() + 17;
        let key = crate::catalog::page_key(&rtdb_value::object::ObjectName {
            space: image.database_id().into(), seq: crate::catalog::readback::LEAF_PAGE_SEQ + reserved,
        }).unwrap();
        store.admit_object(&key).await.unwrap();
        let (rebased_root, sealed) = write_root(&image, &before, through, &store).await.unwrap();
        let width = image.next_page() - before.next_page();
        assert_eq!(sealed.next_page(), reserved + 1 + width);

        // A follower applies exactly the same translation to its checkpoint.
        let publish = RootPublish {
            through, frontier: parent.head().basis.version(), root: rebased_root.digest,
            chain: [0; 32], fold: sealed.fold_digest(through).unwrap(),
            t_through: parent.head().system_time, reader_lease_floor: Timestamp::MIN, writer_history_floor: 0,
        };
        let mut wrong = publish.clone();
        wrong.fold[0] ^= 1;
        assert!(image.clone().for_publication(before.next_page(), &wrong).await.unwrap().is_none());
        let adopted = image.for_publication(before.next_page(), &publish).await.unwrap().unwrap();
        assert_eq!(adopted.next_page(), sealed.next_page());
        assert_eq!(adopted.top_digest(through).unwrap(), rebased_root.digest);
        assert!(adopted.matches_publication(&publish).unwrap());

        // The same state written again is another root, and a follower takes the salt of the page that its record names.
        let (again, resealed) = write_root(&sealed, &sealed, through, &store).await.unwrap();
        assert_ne!(again.digest, rebased_root.digest);
        assert!(!resealed.matches_publication(&publish).unwrap());
        let second = RootPublish { root: again.digest, fold: resealed.fold_digest(through).unwrap(), ..publish.clone() };
        assert!(adopted.clone().for_publication(adopted.next_page(), &second).await.unwrap().unwrap().matches_publication(&second).unwrap());
        let top = crate::catalog::root_key(&again, catalogs.lineage_keys.object_names()).unwrap();
        assert!(RetirementProbe::begin(&store, &top).await.unwrap().close(&store).await.unwrap());
        retirement.retire(&store, &top).await.unwrap();
        assert_eq!(adopted.clone().for_publication(adopted.next_page(), &second).await.unwrap_err().code, crate::errors::ROOT_COLLECTED);

        // The rebased root also installs cleanly from storage.
        let installed = BoundedCatalog::install(
            rebased_root,
            Arc::clone(&store),
            catalogs.lineage_keys.object_names().clone(),
            Arc::clone(&catalogs.cache),
            catalogs.head_extension,
        ).await.unwrap();
        assert_eq!(installed.next_page(), sealed.next_page());
    }
}

