//! Collection (IDEAL §5): one database at a time, driven by the events that retire its files, never by a pass over
//! the domain. Several collectors may run for one database at once; no clock and no grace decide a deletion, and a
//! history pin stops protecting root objects once a keeper witness the collector fetched passes its expiry.
//!
//! - Each writer registers its retained roots under `roots/<db_id>`, before it publishes a new one, and records what
//!   each root retires under `collection/retired/<db_id>` ([`retirements`]) before its `RootPublish`.
//! - A pass reads the database's retirement records and upload tags.
//!   A reverse birth-root reference can lead to another reader only if its snapshot names the candidate object.
//!   The catalog pages that make this decision stay until the referring edge leaves.
//! - A root of `D` at or past the position a record names reaches nothing the record retires, since a retired file
//!   never reappears; a record waits while `D` still has a current root before that position.
//! - Before a deletion the collector rereads the registry and the relevant edges and checks their current roots.
//! - A root that leaves the registry is no longer walked; a read still on it restarts on its database's newest root
//!   once a file it needs has gone.
//! - A declared loss's database releases its roots once its `End` names a successor with a registered root of its own
//!   ([`Reclamation::release_lost`]): from then on its own roots are no longer current, and ordinary reachability takes
//!   what no live root reaches. Once its last child and fork edge are gone, disposal sweeps its prefixes and removes
//!   it from the lineage.
//! - Each object a pass deletes has every page punctured in its publication keyring, so no copy of it opens once the
//!   keyring's leases end, and a keyring goes once nothing it covers is left (IDEAL §5, GC step 5).
use crate::erasure_writer::domain::{DisposalStep, DomainStorage};

use rtdb_store::ObjectStore as _;
use rtdb_store::ObjectRead;
use rtdb_reclaim::collection::{BirthEdges, CatalogRoot, CurrentReaders, Readers, disposal::Disposal};
use rtdb_reclaim::collection::placed::{Coverage, PlacedHistory};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

use bytes::Bytes;
use logkeeper_contract::{Head, Versioned};
use futures::StreamExt;
use rtdb_fold_persisted::pages::{BoundedCatalog, Successors, reachable_index_pages, reachable_pages};
use rtdb_store::key::ObjectKey;
use rtdb_unit_store::ObjectStore;
use rtdb_store::error::Error as StorageError;
use rtdb_unit_store::sealing::Passthrough;
use rtdb_unit_store::unit_store::UnitStore;
use {rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_budget::kernel::{KeyringId, ObjectRef, UnitSeal}};
use rtdb_log::{DatabaseLog, WitnessSource as _, restorable_floor::RestorableFloor};
use uuid::Uuid;

use super::{collector::Collector, erasure::{LineageScope, LineageSuccessors}};
use rtdb_unit_store::disposal::{DisposalTombstone, disposed, forget_left_child, forget_tombstones};
use rtdb_unit_store::versioned::delete_missing_ok;
use rtdb_unit_store::crypt::{lineage, lineage_secrets};
use rtdb_fold_persisted::catalog::roots::FollowedSuccessors;
use rtdb_unit_store::disposal::{loss_released, released};

mod retirement_seals;
mod root_objects;

use rtdb_unit_store::retirements::{self, Retirement};
use rtdb_unit_store::root_registry::{Registry, deregister_roots, has_registered_root, read_registry, registered_root, registry};
use rtdb_fold_persisted::pages::root_ref;


const PAGES: &str = "catalog";
const OBJECTS: &str = "~objects";

/// What one collection pass of a database did.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Collected {
    pub deleted: usize,
    /// Retirement records and orphaned uploads a later event has to come back for.
    pub pending: usize,
    /// Physical bytes among otherwise eligible objects whose generation reach is unknown.
    pub bytes_held_unknown: u64,
}

/// What a database's collection audit read. It never deletes or starts a pass.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Audit {
    pub members: BTreeSet<Uuid>,
    pub retirements: BTreeMap<Uuid, usize>,
    pub tagged: BTreeMap<Uuid, usize>,
    pub disposed: usize,
    /// Stored objects that no upload tag, retirement record, unrooted entry or reachable root accounts for.
    pub strays: Vec<ObjectKey>,
    /// Databases whose storage could not be read. The audit names no stray while any is listed.
    pub unreadable: BTreeSet<Uuid>,
}

/// How far collecting a disposed database id has got.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DisposalProgress {
    /// Something is left; `until` is the earliest instant more of it can go.
    Remaining { until: Timestamp },
    /// Its registry, its prefixes, its erase ledger and its erasure patches are all gone.
    Gone,
}

/// What one sweep of a disposed database's prefixes did.
struct Swept {
    deleted: usize,
    /// Whether nothing is left.
    gone: bool,
    /// The earliest `erase_by` of an erase that condemned a file the sweep kept.
    condemned: Option<Timestamp>,
    /// The condemned files a live database still reaches past that deadline.
    incidents: Vec<super::erasure::ErasureIncident>,
}

pub(crate) fn micros(duration: Duration) -> i64 { i64::try_from(duration.as_micros()).unwrap_or(i64::MAX) }

/// The code of a release asked before the lost database's successor has registered a root of its own.
pub const LOSS_SUCCESSOR_UNROOTED: &str = "rtdb.multi/loss-successor-unrooted";

pub(crate) async fn disposal(store: &dyn ObjectStore, db_id: Uuid) -> Result<Disposal> {
    if rtdb_unit_store::disposal::disposed(store, db_id).await? {
        return Ok(Disposal::Disposing);
    }
    let rooted = !store.list(Some(&rtdb_fold_persisted::placed_roots::roots_prefix_key(db_id)?)).await?.is_empty();
    Ok(if rooted || released(store, db_id).await? { Disposal::Undisposed } else { Disposal::Absent })
}

/// Passive: the second witness of a release, read from storage: the successor the lost `End` names has a registered
/// root of its own. Only [`SuccessorRooted::read`] builds one.
#[derive(Clone, Copy, Debug)]
struct SuccessorRooted {
    lost: Uuid,
}

impl SuccessorRooted {
    /// Refuses [`LOSS_SUCCESSOR_UNROOTED`] while `lost`'s successor has no registered root.
    async fn read(store: &dyn ObjectStore, lost: rtdb_log::lost_end::LostEnd) -> Result<Self> {
        if !has_registered_root(store, lost.successor()).await? {
            return Err(Anomaly::new(rtdb_value::error::AnomalyCategory::Busy, LOSS_SUCCESSOR_UNROOTED, format!(
                "{} keeps its roots until its successor {} registers one of its own", lost.db(), lost.successor())));
        }
        Ok(Self { lost: lost.db() })
    }
}

pub struct Reclamation<'a> {
    storage: &'a crate::erasure_writer::domain::DomainStorage,
}

/// The erasure band's [`Collection`](crate::erasure_writer::domain::Collection) implementation over the asking domain.
pub struct ByReachability;

#[async_trait::async_trait]
impl crate::erasure_writer::domain::Collection for ByReachability {
    async fn dispose(&self, storage: &DomainStorage, pool: &rtdb_log::PoolLog, ended: rtdb_store::directory::log_ended::LogEnded) -> Result<DisposalStep> {
        use super::erasure::{DISPOSAL_AWAITS_DESTROY, DISPOSAL_AWAITS_RESOLUTION};

        let reclamation = Reclamation::over(storage);
        let collector = Collector::over(storage);
        if let Some(until) = collector.retained_disposal_until(ended).await {
            reclamation.discharge_custody_destroys(ended.db()).await?;
            return Ok(DisposalStep::Remaining { until });
        }
        let disposed = async {
            if let Some(predecessor) = reclamation.lost_predecessor(ended.db()).await?
                && let Some(lost) = pool.lost_end(predecessor).await?
            {
                reclamation.release_lost_to_dropped(lost, ended).await?;
            }
            collector.dispose(ended).await
        }.await;
        match disposed {
            Ok(()) => {},
            Err(error) if matches!(error.code.as_str(), DISPOSAL_AWAITS_DESTROY | DISPOSAL_AWAITS_RESOLUTION) => return Ok(DisposalStep::Deferred),
            Err(error) => return Err(error),
        }
        match reclamation.collect_disposed(ended.db()).await {
            Ok(DisposalProgress::Gone) => Ok(DisposalStep::Gone),
            Ok(DisposalProgress::Remaining { until }) => Ok(DisposalStep::Remaining { until }),
            Err(error) if matches!(error.code.as_str(), "rtdb/not-disposed" | DISPOSAL_AWAITS_DESTROY) => Ok(DisposalStep::Deferred),
            Err(error) => Err(error),
        }
    }

    async fn collect_parked(&self, storage: &DomainStorage, pool: &rtdb_log::PoolLog, db: Uuid) -> Result<()> {
        let reclamation = Reclamation::over(storage);
        reclamation.collect_db(&pool.database(db)).await?;
        let Some(lost) = reclamation.lost_predecessor(db).await? else { return Ok(()) };
        let Some(ended) = pool.lost_end(lost).await? else { return Ok(()) };
        match reclamation.release_lost(ended).await {
            Ok(_) => Ok(()),
            Err(error) if error.code == LOSS_SUCCESSOR_UNROOTED => Ok(()),
            Err(error) => Err(error),
        }
    }

    async fn close_fork_edge(&self, storage: &DomainStorage, parent: &DatabaseLog, child: Uuid) -> Result<()> {
        Reclamation::over(storage).close_fork_edge(parent, child).await
    }

    async fn audit(&self, storage: &DomainStorage, db: Uuid) -> Result<()> {
        let audit = Reclamation::over(storage).audit(db).await?;
        report(storage.domain().as_str(), db, &audit);
        Ok(())
    }

    async fn page_unfinished_drop(&self, storage: &DomainStorage, db: Uuid, deadline: Option<Timestamp>) {
        Collector::over(storage).page_unfinished_drop(db, deadline).await;
    }

    async fn page_unread_suspension(&self, storage: &DomainStorage, db: Uuid, end: u64, erase_by: Timestamp) {
        super::erasure::raise_if_suspended_segment_late(storage, db, end, erase_by).await;
    }

    async fn collect(
        &self, storage: &crate::erasure_writer::domain::DomainStorage, log: &DatabaseLog, head: &Versioned<Head>,
    ) -> Result<()> {
        Reclamation::over(storage).collect_confirmed(log, head).await.map(drop)
    }

    async fn run_erasures(&self, storage: &crate::erasure_writer::domain::DomainStorage, issuer: Uuid) -> Result<()> {
        Collector::over(storage).run_erasures(issuer).await.map(drop)
    }

    async fn discharge_custody_destroys(&self, storage: &crate::erasure_writer::domain::DomainStorage, db: Uuid) -> Result<Vec<[u8; 16]>> {
        let discharged = Reclamation::over(storage).discharge_custody_destroys(db).await?;
        Ok(discharged.into_iter().filter(|owed| owed.origin == db).map(|owed| owed.group).collect())
    }

    fn followed_successors(&self, store: Arc<dyn ObjectStore>, units: UnitStore, database: Uuid) -> Arc<dyn FollowedSuccessors> {
        Arc::new(LineageScope::new(store, units, database))
    }

    fn successors_through(&self, store: Arc<dyn ObjectStore>, units: UnitStore, database: Uuid, chain: &[Uuid]) -> Arc<dyn Successors> {
        Arc::new(LineageSuccessors::resolved(store, units, database, chain))
    }
}

fn report(domain: &str, db: uuid::Uuid, audit: &Audit) {
    tracing::info!(domain, database = %db, members = audit.members.len(),
        retirements = audit.retirements.values().sum::<usize>(), retiring_databases = audit.retirements.len(),
        tagged = audit.tagged.values().sum::<usize>(), tagging_databases = audit.tagged.len(),
        disposed = audit.disposed, strays = audit.strays.len(), "Audited database collection");
    for member in &audit.unreadable {
        tracing::warn!(domain, database = %member,
            "The audit could not read a database's collection state, and names no stray until it can");
    }
    for stray in &audit.strays {
        tracing::error!(domain, key = %stray,
            "A stored object has no upload tag, no record names it and no root reaches it");
    }
}

impl<'a> Reclamation<'a> {
    pub fn over(storage: &'a crate::erasure_writer::domain::DomainStorage) -> Self {
        Self { storage }
    }

    /// Executes each custody key destroy owed by `db_id` whose revocation its masking mark names:
    /// destroys each key in the key home, drops this node's plaintext of its group, then deletes its record. One whose
    /// revocation the mark does not name yet stays owed. Returns the destroys it executed.
    /// A database with no birth record left, or never one, belongs to no family that could owe one.
    pub(crate) async fn discharge_custody_destroys(&self, db_id: Uuid) -> Result<Vec<rtdb_unit_store::custody_due::OwedDestroy>> {
        let store = self.storage.store().as_ref();
        match lineage_secrets::lineage_of(store, db_id).await {
            Ok(lineage) => {
                let owed = rtdb_unit_store::custody_due::owed_by(store, lineage, db_id).await?;
                let count = owed.len();
                let discharged = self.discharge_destroys(owed).await;
                if discharged.as_ref().map_or(true, |settled| settled.len() < count)
                    && let Err(error) = self.refuse_while_owed(db_id, lineage, Some(db_id)).await
                    && error.code != super::erasure::DISPOSAL_AWAITS_DESTROY
                {
                    return Err(error);
                }
                discharged
            }
            Err(error) if error.code == "rtdb/lineage-unresolved" => Ok(Vec::new()),
            Err(error) => Err(error),
        }
    }

    /// The origin's revocation evidence stays until its destroys have completed.
    /// A founder with no remaining edges checks the family before its final sweep.
    async fn discharge_before_disposal(&self, db_id: Uuid) -> Result<()> {
        let store = self.storage.store().as_ref();
        match lineage_secrets::lineage_of(store, db_id).await {
            Ok(lineage) => {
                let manifest = lineage::lineage(store, db_id).await?;
                let origin = if lineage == db_id && !manifest.has_live_children() && manifest.edges.is_empty() {
                    self.discharge_family_destroys(lineage).await?;
                    None
                } else {
                    self.discharge_destroys(rtdb_unit_store::custody_due::owed_by(store, lineage, db_id).await?).await?;
                    Some(db_id)
                };
                self.refuse_while_owed(db_id, lineage, origin).await
            }
            Err(error) if error.code == "rtdb/lineage-unresolved" => Ok(()),
            Err(error) => Err(error),
        }
    }

    /// Refuses [`DISPOSAL_AWAITS_DESTROY`](super::erasure::DISPOSAL_AWAITS_DESTROY) while the fork family `lineage`
    /// owes a destroy `origin` originated, or any destroy where `origin` is `None`, raising
    /// [`super::erasure::ErasureIncident::DisposalAwaitsDestroy`] once the earliest such deadline is within
    /// [`DEADLINE_MARGIN`](super::erasure::DEADLINE_MARGIN).
    async fn refuse_while_owed(&self, database: Uuid, lineage: Uuid, origin: Option<Uuid>) -> Result<()> {
        let store = self.storage.store().as_ref();
        let owed = match origin {
            Some(origin) => rtdb_unit_store::custody_due::owed_by(store, lineage, origin).await?,
            None => rtdb_unit_store::custody_due::owed(store, lineage).await?,
        };
        let Some(due) = owed.iter().min_by_key(|owed| owed.deadline) else { return Ok(()) };
        if super::erasure::within_margin(self.storage, due.deadline).await {
            super::erasure::ErasureIncident::DisposalAwaitsDestroy {
                database, origin: due.destroy.origin, group: due.destroy.group, deadline: due.deadline,
            }.raise();
        }
        Err(Anomaly::new(rtdb_value::error::AnomalyCategory::Busy, super::erasure::DISPOSAL_AWAITS_DESTROY, format!(
            "{database} is not disposed while its fork family owes {} custody key destroys, the first due by {}", owed.len(), due.deadline.0)))
    }

    async fn discharge_family_destroys(&self, lineage: Uuid) -> Result<Vec<rtdb_unit_store::custody_due::OwedDestroy>> {
        self.discharge_destroys(rtdb_unit_store::custody_due::owed(self.storage.store().as_ref(), lineage).await?).await
    }

    async fn discharge_destroys(&self, owed: Vec<rtdb_unit_store::custody_due::Owed>) -> Result<Vec<rtdb_unit_store::custody_due::OwedDestroy>> {
        let store = self.storage.store().as_ref();
        let mut masked = std::collections::BTreeMap::<Uuid, rtdb_fold_persisted::ledger::erase_ledger::MaskedThrough>::new();
        let mut discharged = Vec::new();
        for owed in owed {
            let origin = owed.destroy.origin;
            let through = match masked.get(&origin) {
                Some(through) => *through,
                None => *masked.entry(origin).or_insert(
                    rtdb_fold_persisted::ledger::erase_ledger::MaskedThrough::of(self.storage.collection_masking_marks(), store, self.storage.domain_name(), origin).await?),
            };
            if !through.covers(origin, owed.revocation) { continue; }
            self.storage.destroy_custody(&owed, &through).await?;
            self.storage.units().forget_custody(origin.into_bytes(), owed.destroy.group);
            rtdb_unit_store::custody_due::discharged(store, owed.destroy).await?;
            discharged.push(owed.destroy);
        }
        Ok(discharged)
    }
}

/// A root with the database whose lineage names its top page, which a walk of it has to know.
#[derive(Clone, Copy, Debug)]
struct DbRoot {
    db: Uuid,
    root: ObjectRef,
}

fn db_root(db: Uuid, through: u64, digest: [u8; 32]) -> DbRoot { DbRoot { db, root: root_ref(db, through, digest) } }

/// Passive state of one collection pass. Catalog snapshots identify which fork edges can share a candidate.
struct Reachability<'a> {
    reclamation: &'a Reclamation<'a>,
    disposed: bool,
    roots: BTreeSet<CatalogRoot>,
    probes: BranchProbes<'a>,
    reached: BTreeMap<CatalogRoot, BTreeSet<ObjectKey>>,
}

struct CollectionEvidence<'a> {
    store: &'a dyn ObjectStore,
    decision: RemovalDecision,
    held: BTreeMap<ObjectKey, u64>,
}

enum RemovalDecision {
    Unknown,
    Live { history: PlacedHistory, after: u64, through: u64 },
    Disposed,
}

impl CollectionEvidence<'_> {
    async fn permits_removal(&mut self, key: &ObjectKey) -> Result<bool> {
        match &self.decision {
            RemovalDecision::Disposed => Ok(true),
            RemovalDecision::Live { history, after, through } => Ok(!history.names_object(*after, *through, key)),
            RemovalDecision::Unknown => {
                if !self.held.contains_key(key) {
                    match self.store.head_fresh(key).await {
                        Ok(object) => { self.held.insert(key.clone(), object.size); }
                        Err(StorageError::MissingObject(_)) => {}
                        Err(error) => return Err(error.into()),
                    }
                }
                Ok(false)
            }
        }
    }

    fn bytes_held_unknown(&self) -> u64 {
        self.held.values().copied().fold(0, u64::saturating_add)
    }
}

impl<'a> Reachability<'a> {
    async fn of(reclamation: &'a Reclamation<'a>, db: Uuid) -> Result<Self> {
        let mut reach = Self {
            reclamation, disposed: false, roots: BTreeSet::new(),
            probes: BranchProbes::new(reclamation.storage), reached: BTreeMap::new(),
        };
        reach.refresh(db).await?;
        Ok(reach)
    }

    async fn refresh(&mut self, db: Uuid) -> Result<()> {
        let store = self.reclamation.storage.store().as_ref();
        self.disposed = disposed(store, db).await?;
        self.roots = current_roots(store, db, self.disposed).await?;
        Ok(())
    }

    fn holds_before(&self, db: Uuid, at: u64) -> bool {
        self.roots.iter().any(|(owner, through, _)| *owner == db && *through < at)
    }

    async fn reader(&mut self, db: Uuid, key: &ObjectKey, readers: Readers) -> Result<Option<Uuid>> {
        let mut current = RootReads {
            reclamation: self.reclamation, start: db, roots: &self.roots, reached: &mut self.reached,
        };
        rtdb_reclaim::collection::reach(&mut current, &mut self.probes, db, key, readers).await
    }
}

struct RootReads<'a, 'pass> {
    reclamation: &'pass Reclamation<'a>,
    start: Uuid,
    roots: &'pass BTreeSet<CatalogRoot>,
    reached: &'pass mut BTreeMap<CatalogRoot, BTreeSet<ObjectKey>>,
}

impl CurrentReaders for RootReads<'_, '_> {
    async fn disposed(&self, database: Uuid) -> Result<bool> {
        disposed(self.reclamation.storage.store().as_ref(), database).await
    }

    async fn contains(&mut self, member: Uuid, key: &ObjectKey) -> Result<bool> {
        let store = self.reclamation.storage.store().as_ref();
        let other_roots;
        let roots = if member == self.start {
            self.roots
        } else {
            other_roots = current_roots(store, member, disposed(store, member).await?).await?;
            &other_roots
        };
        for &root in roots {
            let (owner, through, digest) = root;
            if let std::collections::btree_map::Entry::Vacant(entry) = self.reached.entry(root) {
                let mut reached = BTreeSet::new();
                self.reclamation.reach(&[db_root(owner, through, digest)], &mut reached).await?;
                entry.insert(reached);
            }
            if self.reached[&root].contains(key) { return Ok(true); }
        }
        Ok(false)
    }
}

/// Passive cache of the snapshot at each reverse reference reached during a pass.
pub(crate) struct BranchProbes<'a> {
    reclamation: Reclamation<'a>,
    pages: BTreeMap<CatalogRoot, BTreeSet<ObjectKey>>,
    objects: BTreeMap<CatalogRoot, BTreeSet<ObjectKey>>,
}

impl<'a> BranchProbes<'a> {
    pub(crate) fn new(storage: &'a crate::erasure_writer::domain::DomainStorage) -> Self {
        Self { reclamation: Reclamation::over(storage), pages: BTreeMap::new(), objects: BTreeMap::new() }
    }

    async fn pages(&mut self, root: CatalogRoot) -> Result<&BTreeSet<ObjectKey>> {
        if let std::collections::btree_map::Entry::Vacant(entry) = self.pages.entry(root) {
            let storage = self.reclamation.storage;
            let cache = crate::erasure_writer::page_cache(storage.options().cache_bytes, &storage.options().memory);
            let pages = reachable_index_pages(root_ref(root.0, root.1, root.2), storage.store().clone(), storage.object_names(root.0).await?, cache);
            futures::pin_mut!(pages);
            let mut reached = BTreeSet::new();
            while let Some(page) = pages.next().await { reached.insert(page?); }
            entry.insert(reached);
        }
        Ok(&self.pages[&root])
    }
}

impl BirthEdges for BranchProbes<'_> {
    async fn incoming(&self, child: Uuid) -> Result<Option<(Uuid, CatalogRoot)>> {
        let store = self.reclamation.storage.store().as_ref();
        Ok(lineage::incoming_birth_catalog(store, child).await?
            .map(|(owner, (at, digest))| (owner, (owner, at, digest))))
    }

    async fn outgoing(&self, parent: Uuid) -> Result<Vec<(Uuid, CatalogRoot)>> {
        let store = self.reclamation.storage.store().as_ref();
        Ok(lineage::live_birth_catalogs(store, parent).await?.into_iter()
            .map(|(child, (at, digest))| (child, (parent, at, digest))).collect())
    }

    async fn shares(&mut self, root: CatalogRoot, wanted: &BTreeSet<ObjectKey>) -> Result<bool> {
        if let std::collections::btree_map::Entry::Vacant(entry) = self.objects.entry(root) {
            let mut objects = BTreeSet::new();
            self.reclamation.reach_catalogs(&[db_root(root.0, root.1, root.2)], &mut objects, true).await?;
            entry.insert(objects);
        }
        Ok(!self.objects[&root].is_disjoint(wanted))
    }

    async fn protects_page(&mut self, root: CatalogRoot, key: &ObjectKey) -> Result<bool> {
        Ok(self.pages(root).await?.contains(key))
    }
}

/// The database's own current roots, including registered roots and open edges.
async fn current_roots(store: &dyn ObjectStore, member: Uuid, disposed: bool) -> Result<BTreeSet<CatalogRoot>> {
    let manifest = lineage::lineage(store, member).await?;
    let mut roots: BTreeSet<_> = manifest.edges.values().flat_map(|edge| edge.pinned())
        .map(|(at, digest)| (member, *at, *digest)).collect();
    if let Some(registry) = read_registry(store, member).await? {
        roots.extend(registry.walked().map(|(through, digest)| (member, *through, *digest)));
    }
    if !disposed && !released(store, member).await? {
        match rtdb_fold_persisted::placed_roots::newest_cold(store, member).await? {
            Some(rtdb_fold_persisted::placed_roots::ColdRoot::Fork(fork)) => {
                roots.insert((fork.catalog_owner(), fork.at, fork.catalog_root().digest));
            }
            Some(rtdb_fold_persisted::placed_roots::ColdRoot::Root(root)) => {
                roots.insert((member, root.root_publish.through.0, root.root_publish.root));
            }
            Some(rtdb_fold_persisted::placed_roots::ColdRoot::Empty { .. }) | None => {}
        }
    }
    Ok(roots)
}

impl Reclamation<'_> {
    async fn collection_evidence(&self, db: Uuid, through: Option<u64>) -> Result<CollectionEvidence<'_>> {
        let store = self.storage.store().as_ref();
        let decision = match self.storage.placed_reclaim(db)?.history().await? {
            Some(history) if history.disposal().is_some() => RemovalDecision::Disposed,
            Some(history) => match (through, rtdb_fold_persisted::placed_roots::newest_root(store, db).await?) {
                (Some(through), Some(root)) => {
                    let after = root.root_publish.through.0;
                    if history.collection((after, root.root_publish.root), through) == Coverage::Known {
                        RemovalDecision::Live { history, after, through }
                    } else {
                        RemovalDecision::Unknown
                    }
                }
                _ => RemovalDecision::Unknown,
            },
            None => RemovalDecision::Unknown,
        };
        Ok(CollectionEvidence { store, decision, held: BTreeMap::new() })
    }

    /// Closes a settled or aborted child's edge from the parent's lineage manifest without waking the parent.
    /// A collection pass follows because the edge may have been the last reference to the roots it pinned.
    pub async fn close_fork_edge(&self, parent: &DatabaseLog, child: Uuid) -> Result<()> {
        let database = parent.database();
        lineage::close_edge(self.storage.store().as_ref(), database, child).await?;
        if let Err(error) = self.collect_db(parent).await {
            tracing::warn!(%database, code = %error.code, "Could not collect after a fork edge closed");
        }
        Ok(())
    }

    /// Whether `db_id`'s root through `through` with top digest `digest` is still registered, so that collection walks from it.
    /// A reader leases a root first and checks this second: once both hold, collection can no longer take the root's files.
    pub async fn root_registered(&self, db_id: Uuid, through: u64, digest: [u8; 32]) -> Result<bool> {
        registered_root(self.storage.store().as_ref(), db_id, through, digest).await
    }

    /// One collection pass of `db` (IDEAL §5), run by each event that may let one of its files go: a root cut's
    /// `Collect` item, an epoch trim, a fork edge closing or a pin released (for the parent), a writer epoch ending, and a
    /// disposal.
    ///
    /// - Each retirement record of the database whose objects no current root of its lineage reaches is carried out and deleted.
    /// - Each object `db` uploaded under an ended writer epoch and no current root reaches is deleted, unless a `Publish` that
    ///   names it waits for a root.
    /// - Its superseded root objects are retired.
    /// - A disposed database is collected as [`Self::collect_disposed`] does, and one whose disposal finished has nothing left.
    /// - A lost database waits for [`Self::release_lost`] to mark it released.
    pub async fn collect_db(&self, log: &DatabaseLog) -> Result<Collected> {
        let observed = match log.observe_head().await {
            Ok(observed) => observed,
            Err(logkeeper_contract::Refusal::NotFound) => {
                return self.collect_after_head(log.database(), false, None, None).await;
            }
            Err(error) => return Err(rtdb_log::log_error(error)),
        };
        let db = log.database();
        log.check_head(&observed.head.value).map_err(rtdb_log::log_error)?;
        let floor = RestorableFloor::from_head(&observed.head).map_err(rtdb_log::log_error)?;
        if rtdb_fold_persisted::placed_roots::ColdImage::of_cold_head(&observed.head.value).is_some()
            && let Some(witnessed) = self.witnessed_lower(db).await
        {
            let database = self.storage.reader_at_head(log.clone(), observed.head.clone(), self.storage.store().as_ref(), None).await?;
            let candidate = database.fork_history().retention_floor(Some(witnessed)).await?;
            if candidate.position > floor.position {
                let archive = rtdb_unit_store::seal_archive::Archive::new(self.storage.store().as_ref(), self.storage.domain_name(), db);
                if archive.cut(candidate.position).await?.is_none() {
                    return Err(Anomaly::new(rtdb_value::error::AnomalyCategory::Unavailable, "rtdb.adapter/seal-unavailable",
                        "The parked floor's Exact seal is unavailable"));
                }
                let raised = log.raise_restorable_floor(observed, candidate).await.map_err(rtdb_log::write_error)?;
                return self.collect_confirmed(log, &raised).await;
            }
        }
        self.collect_confirmed(log, &observed.head).await
    }

    async fn collect_confirmed(&self, log: &DatabaseLog, head: &Versioned<Head>) -> Result<Collected> {
        log.check_head(&head.value).map_err(rtdb_log::log_error)?;
        let lost = rtdb_log::lost_end::LostEnd::is_lost(&head.value);
        let through = match &head.value {
            Head::Cold(image) => Some(image.cut.through.0),
            Head::End { end, .. } => Some(end.0),
            Head::Hot { segment, .. } => match rtdb_log::FreshProbe::new(log.clone()).cut().await {
                Ok(rtdb_log::FreshCut::Hot { segment: observed, target, .. }) if observed == *segment => Some(target.0),
                _ => None,
            }
        };
        self.collect_after_head(log.database(), lost, Some(head), through).await
    }

    pub(crate) async fn collect_after_head(&self, db: Uuid, lost: bool, head: Option<&Versioned<Head>>, through: Option<u64>) -> Result<Collected> {
        if let Some(head) = head.filter(|head| matches!(&head.value, Head::Cold(_))) {
            let floor = RestorableFloor::from_head(head).map_err(rtdb_log::log_error)?;
            self.storage.placed_reclaim(db)?.fold_confirmed_floor(floor.position).await?;
        }
        let status = self.collect_placement(db, lost, head, through).await?;
        self.storage.observe_reclaim_bytes_held_unknown(db, status.bytes_held_unknown);
        Ok(status)
    }

    async fn collect_placement(&self, db: Uuid, lost: bool, head: Option<&Versioned<Head>>, through: Option<u64>) -> Result<Collected> {
        let store = self.storage.store().as_ref();
        match disposal(store, db).await? {
            Disposal::Disposing => return Ok(self.dispose_pass(db).await?.0),
            Disposal::Absent => return Ok(Collected::default()),
            Disposal::Undisposed => {}
        }
        if released(store, db).await? {
            let lineage = lineage::lineage(store, db).await?;
            if !lineage.has_live_children() && lineage.edges.is_empty() {
                DisposalTombstone::write(store, db, lineage.parent()).await?;
                return Ok(self.dispose_pass(db).await?.0);
            }
            self.finish_disposal(db).await?;
        } else if lost {
            return Ok(Collected::default());
        }
        self.collect_retired(db, head, through).await
    }

    async fn collect_retired(&self, db: Uuid, head: Option<&Versioned<Head>>, through: Option<u64>) -> Result<Collected> {
        let store = self.storage.store().as_ref();
        let keep_upload_tags = self.storage.fork_staging(rtdb_store::directory::Db(db))?.has_writers().await?;
        let records = retirements::pending(store, db).await?;
        // A loss can begin after the pass read the head, before it listed the records.
        if records.iter().any(|(_, record)| record.at == retirements::DISPOSED_AT)
            && !released(store, db).await?
        {
            return Ok(Collected { pending: records.len(), ..Collected::default() });
        }
        self.discharge_custody_destroys(db).await?;
        let mut family = Reachability::of(self, db).await?;
        let mut evidence = self.collection_evidence(db, through).await?;
        let mut collected = self.settle_records(&mut family, &mut evidence, db, records, keep_upload_tags).await?;
        if !keep_upload_tags {
            collected.deleted += self.collect_orphans(&mut family, &mut evidence, db, head).await?;
        }
        if let Some(head) = head {
            let cache = crate::erasure_writer::page_cache(self.storage.options().cache_bytes, &self.storage.options().memory);
            collected.deleted += root_objects::retire_root_objects(
                self.storage.store(), self.storage.object_names(db).await?, cache, db, self.witnessed_lower(db).await, head, &mut evidence,
            ).await?;
        }
        collected.bytes_held_unknown = evidence.bytes_held_unknown();
        Ok(collected)
    }

    /// A keeper-witnessed lower bound on now, reused within Logkeeper's `witness_reuse` and widened down for the time
    /// since, which judges whether `db`'s history pins have expired without waking it. `None` where no witness source
    /// is wired or the round fails: only the database's folded witness judges its pins then, which retires late, never
    /// early.
    async fn witnessed_lower(&self, db: Uuid) -> Option<Timestamp> {
        let witnesses = self.storage.collection_clock()?;
        match witnesses.bounded_time().await {
            Ok(witnessed) => Some(witnessed.lower),
            Err(error) => {
                tracing::debug!(database = %db, code = %error.code, "No keeper witness for collection; pins are judged by the folded one");
                None
            }
        }
    }

    /// Carries out `db`'s retirement records: for each, in root order, deletes every object it retires that no current
    /// root of the lineage reaches, then the record once none is left. Untags first what a root of `db` that was
    /// published adds, since reachability governs it from then on.
    async fn settle_records(
        &self, family: &mut Reachability<'_>, evidence: &mut CollectionEvidence<'_>, db: Uuid, records: Vec<(ObjectKey, Retirement)>,
        keep_upload_tags: bool,
    ) -> Result<Collected> {
        let store = self.storage.store().as_ref();
        if records.is_empty() {
            return Ok(Collected::default());
        }
        let landed = self.landed_roots(db, &records).await?;
        let tags = if keep_upload_tags { BTreeMap::new() } else { rtdb_unit_store::upload_tags::of(store, db).await? };
        for (_, record) in records.iter().filter(|(_, record)| landed.contains(&(record.at, record.root))) {
            for key in record.added()? {
                if let Some(tags) = tags.get(&key) { rtdb_unit_store::upload_tags::untag(store, tags).await?; }
            }
        }
        let mut collected = Collected::default();
        for (record_key, record) in records {
            if family.holds_before(db, record.at) {
                collected.pending += 1;
                continue;
            }
            let recorded = record.retired()?;
            let seals = retirement_seals::seals(store, &record_key, async {
                self.seals_of(&super::erasure::with_successors(store, self.storage.units(), recorded.clone()).await?).await
            }).await?;
            // The successors an erase named for a retired file go with it: listed first, since the stored seals are where
            // a later pass finds them once the file is gone.
            let mut retired: Vec<ObjectKey> = seals.iter().map(|(key, _)| key.clone()).filter(|key| !recorded.contains(key)).collect();
            retired.extend(recorded);
            let mut left = false;
            let mut deleted = BTreeSet::new();
            for key in retired {
                family.refresh(db).await?;
                if family.holds_before(db, record.at) {
                    left = true;
                    break;
                }
                if family.reader(db, &key, Readers::OtherThan(db)).await?.is_some() {
                    left = true;
                    continue;
                }
                if !evidence.permits_removal(&key).await? {
                    left = true;
                    continue;
                }
                delete_missing_ok(store, &key).await?;
                if let Some(tags) = tags.get(&key) { rtdb_unit_store::upload_tags::untag(store, tags).await?; }
                deleted.insert(key);
            }
            collected.deleted += deleted.len();
            // Settling punctures every object the record retires, not only this pass's deletions: an earlier pass may
            // have deleted some and failed before puncturing them.
            let punctured: Vec<(ObjectKey, Option<UnitSeal>)> = seals.into_iter()
                .filter(|(key, _)| !left || deleted.contains(key))
                .map(|(key, seal)| (key, Some(seal))).collect();
            let punctured = self.unshared(family, db, punctured).await?;
            self.puncture_retired(db, &punctured, BTreeSet::new()).await?;
            if left {
                collected.pending += 1;
            } else {
                retirement_seals::remove_seals(store, &record_key).await?;
                delete_missing_ok(store, &record_key).await?;
            }
        }
        Ok(collected)
    }

    /// The roots of `db`'s retirement `records` whose `RootPublish` landed: those its registry records as published, and
    /// each one a cut's record retires the top page of. A cut names as superseded only the newest root its state has
    /// folded, so the naming is evidence that root landed even where the naming cut's own did not.
    async fn landed_roots(&self, db: Uuid, records: &[(ObjectKey, Retirement)]) -> Result<BTreeSet<(u64, [u8; 32])>> {
        let mut landed: BTreeSet<(u64, [u8; 32])> =
            read_registry(self.storage.store().as_ref(), db).await?.iter().flat_map(Registry::root_published).collect();
        let superseded: BTreeSet<&str> = records.iter()
            .filter(|(_, record)| record.at != retirements::DISPOSED_AT)
            .flat_map(|(_, record)| record.retired.iter().map(String::as_str)).collect();
        let names = self.storage.object_names(db).await?;
        for (_, record) in records.iter().filter(|(_, record)| record.at != retirements::DISPOSED_AT) {
            let top = rtdb_fold_persisted::pages::root_key(&root_ref(db, record.at, record.root), &names)?;
            if superseded.contains(top.as_str()) {
                landed.insert((record.at, record.root));
            }
        }
        Ok(landed)
    }

    /// The seals of those of `keys` stored and sealed under a keyring.
    async fn seals_of(&self, keys: &[ObjectKey]) -> Result<Vec<(ObjectKey, UnitSeal)>> {
        let mut seals = Vec::new();
        for key in keys {
            if let Some(seal) = self.seal_of(key).await? {
                seals.push((key.clone(), seal));
            }
        }
        Ok(seals)
    }

    /// The seal of `key` while it is stored, read before the collector deletes it: `None` for an object sealed under
    /// no keyring, or one already gone.
    async fn seal_of(&self, key: &ObjectKey) -> Result<Option<UnitSeal>> {
        if !rtdb_unit_store::unit_name::is_unit(key) {
            return Ok(None);
        }
        match self.storage.units().seal_of(key).await {
            Ok(seal) => Ok(Some(seal)),
            Err(StorageError::MissingObject(_)) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    /// The keyring step of IDEAL §5 GC: punctures, in its keyring, every page of each object this pass deleted, so that
    /// no copy of it opens once the keyring's leases end; then retires each keyring those objects, or the tags in
    /// `tagged`, name once nothing it covers is left.
    /// A published keyring names its objects, and is retired once none of them is stored. One that names none is
    /// retired once no tag of `db` names it, since no root reaches its objects and only `db`'s writers tag with it.
    /// A keyring the key home no longer holds, or never held, is passed over.
    /// `deleted`, less each object whose keyring entry the keyring records under another name that a current root of
    /// the lineage reaches: puncturing that entry would make the reachable object unreadable. Each ordinal of a
    /// publication keyring is assigned to one name and every in-store copy re-seals, so only a verbatim byte copy under
    /// another name could share an entry; this guards against one rather than relying on that.
    async fn unshared(
        &self, family: &mut Reachability<'_>, db: Uuid, deleted: Vec<(ObjectKey, Option<UnitSeal>)>,
    ) -> Result<Vec<(ObjectKey, Option<UnitSeal>)>> {
        let mut names: BTreeMap<KeyringId, Option<BTreeMap<u32, String>>> = BTreeMap::new();
        let mut kept = Vec::with_capacity(deleted.len());
        for (key, seal) in deleted {
            if let Some(seal) = seal {
                let ring = seal.ring();
                if let std::collections::btree_map::Entry::Vacant(entry) = names.entry(ring) {
                    entry.insert(self.storage.units().keys().named_objects(ring).await?);
                }
                let named = names[&ring].as_ref().and_then(|named| named.get(&u32::from(seal.object)))
                    .filter(|named| named.as_str() != key.as_str()).cloned();
                if let Some(named) = named {
                    let named = ObjectKey::new(named)?;
                    family.refresh(db).await?;
                    if family.reader(db, &named, Readers::Any).await?.is_some() {
                        tracing::warn!(metric = "rtdb_collection_shared_puncture_skipped", %db, object = %key, named = %named,
                            "A deleted object's keyring entry names an object a current root reaches; it is not punctured");
                        continue;
                    }
                }
            }
            kept.push((key, seal));
        }
        Ok(kept)
    }

    async fn puncture_retired(
        &self, db: Uuid, deleted: &[(ObjectKey, Option<UnitSeal>)], tagged: BTreeSet<KeyringId>,
    ) -> Result<()> {
        let keys = self.storage.units().keys();
        let mut rings: BTreeMap<KeyringId, Vec<(&ObjectKey, UnitSeal)>> = tagged.into_iter().map(|ring| (ring, Vec::new())).collect();
        for (key, seal) in deleted {
            if let Some(seal) = seal {
                rings.entry(seal.ring()).or_default().push((key, *seal));
            }
        }
        if rings.is_empty() {
            return Ok(());
        }
        let mut remaining_tags = None;
        for (ring, objects) in rings {
            let Some(named) = keys.recorded_objects(ring).await? else { continue };
            for (key, seal) in objects {
                match self.storage.units().puncture_object(key, seal).await {
                    Ok(()) | Err(StorageError::KeyPunctured { .. }) => {}
                    Err(error) => return Err(error.into()),
                }
            }
            let emptied = if named.is_empty() {
                if remaining_tags.is_none() {
                    remaining_tags = Some(rtdb_unit_store::upload_tags::of(self.storage.store().as_ref(), db).await?);
                }
                !remaining_tags.iter().flat_map(|tags| tags.values()).flatten().any(|tag| tag.ring == Some(ring))
            } else {
                let mut emptied = true;
                for name in named {
                    match self.storage.store().head_fresh(&ObjectKey::new(name)?).await {
                        Err(StorageError::MissingObject(_)) => {}
                        Ok(_) => { emptied = false; break; }
                        Err(error) => return Err(error.into()),
                    }
                }
                emptied
            };
            if emptied {
                keys.retire(ring).await?;
            }
        }
        Ok(())
    }

    /// Deletes what `db` uploaded under a writer epoch that has ended, and what its erase job uploaded and named, that no
    /// current root of the lineage reaches, keeping what a `Publish` beyond `db`'s newest root names. An object a root
    /// reaches loses its tag instead. An erase upload not yet named stays until `db` is disposed: the job's keyring
    /// swap may still name it.
    /// Reads `db`'s own tags only, so a database whose writer epochs have not changed costs one listing.
    async fn collect_orphans(
        &self, family: &mut Reachability<'_>, evidence: &mut CollectionEvidence<'_>, db: Uuid, head: Option<&Versioned<Head>>,
    ) -> Result<usize> {
        let store = self.storage.store().as_ref();
        let tags = rtdb_unit_store::upload_tags::of(store, db).await?;
        let ended = family.disposed || released(store, db).await?;
        let registry = read_registry(store, db).await?.unwrap_or_default();
        let registered = registry.epoch;
        let archive = rtdb_unit_store::seal_archive::Archive::new(store, self.storage.domain_name(), db);
        let floor = head.map(RestorableFloor::from_head).transpose().map_err(rtdb_log::log_error)?
            .map_or(0, |floor| floor.position);
        let mut expired: BTreeSet<_> = archive.retired(floor).await?.into_iter().collect();
        expired.extend(tags.keys().filter(|key| archive.expired_upload(key, floor)).cloned());
        let collectable = |tag: &rtdb_unit_store::upload_tags::Tag| ended || match tag.db_writer {
            rtdb_unit_store::upload_tags::TagWriter::Epoch(epoch) => epoch < registered,
            rtdb_unit_store::upload_tags::TagWriter::EraseNamed => true,
            rtdb_unit_store::upload_tags::TagWriter::ErasePending => false,
        };
        let mut ended: BTreeMap<_, &[rtdb_unit_store::upload_tags::Tag]> = tags.iter()
            .filter(|(_, tags)| tags.iter().all(collectable))
            .map(|(key, tags)| (key, tags.as_slice())).collect();
        for key in &expired {
            ended.insert(key, tags.get(key).map_or(&[], Vec::as_slice));
        }
        if ended.is_empty() {
            return Ok(0);
        }
        let kept = self.unrooted(db).await?;
        let ended: Vec<_> = ended.into_iter().filter(|(key, _)| {
            expired.contains(*key) || (!kept.contains(*key)
                && (family.disposed || !rtdb_unit_store::receipt_seals::owns(self.storage.domain_name(), db, key)))
        }).collect();
        let candidates: Vec<ObjectKey> = ended.iter().map(|(key, _)| (*key).clone()).collect();
        let seals: BTreeMap<ObjectKey, UnitSeal> = self.seals_of(&candidates).await?.into_iter().collect();
        let (mut deleted, mut rings) = (Vec::new(), BTreeSet::new());
        family.reached.clear();
        family.probes.objects.clear();
        for (key, tags) in ended {
            family.refresh(db).await?;
            if family.reader(db, key, Readers::Any).await?.is_some() || self.is_current_root_object(family, db, key).await? {
                rtdb_unit_store::upload_tags::untag(store, tags).await?;
                continue;
            }
            if !evidence.permits_removal(key).await? { continue; }
            let punctured = self.puncture_then_delete(family, db, key, seals.get(key).copied()).await?;
            rtdb_unit_store::upload_tags::untag(store, tags).await?;
            rings.extend(tags.iter().filter_map(|tag| tag.ring));
            deleted.push((key.clone(), punctured));
        }
        let count = deleted.len();
        self.puncture_retired(db, &deleted, rings).await?;
        let retired = deleted.iter().map(|(key, _)| key).filter(|key| expired.contains(*key)).collect();
        archive.forget_deleted(&retired).await?;
        Ok(count)
    }

    /// Deletes `key`, which no current root of the lineage reaches, after puncturing it under `seal` (IDEAL §5, GC
    /// step 4): a pass that stops in between leaves a punctured object no root reaches, which the next pass deletes, so
    /// no deleted object is ever left open and no record of the pass is needed. Answers the seal it punctured, `None`
    /// where the keyring entry is shared with an object a current root reaches ([`Self::unshared`]).
    async fn puncture_then_delete(
        &self, family: &mut Reachability<'_>, db: Uuid, key: &ObjectKey, seal: Option<UnitSeal>,
    ) -> Result<Option<UnitSeal>> {
        let punctured = match seal {
            Some(seal) => self.unshared(family, db, vec![(key.clone(), Some(seal))]).await?.into_iter().next().and(Some(seal)),
            None => None,
        };
        if let Some(seal) = punctured {
            match self.storage.units().puncture_object(key, seal).await {
                Ok(()) | Err(StorageError::KeyPunctured { .. } | StorageError::UnitKeyMissing { .. }) => {}
                Err(error) => return Err(error.into()),
            }
        }
        delete_missing_ok(self.storage.store().as_ref(), key).await?;
        Ok(punctured)
    }

    /// Whether `key` is the object of a root of `db` that is current: one root retirement, not its tag, governs.
    async fn is_current_root_object(&self, family: &Reachability<'_>, db: Uuid, key: &ObjectKey) -> Result<bool> {
        if !key.as_str().starts_with(&format!("db/{db}/roots/")) {
            return Ok(false);
        }
        let bytes = match self.storage.store().read_object(key, ObjectRead::Fresh).await {
            Ok(bytes) => bytes,
            Err(rtdb_store::error::Error::MissingObject(_)) => return Ok(false),
            Err(error) => return Err(error.into()),
        };
        Ok(match rtdb_fold_persisted::placed_roots::RootObject::decode(&bytes)?.image()?.decode()? {
            rtdb_fold_persisted::placed_roots::ColdRoot::Root(root) => family.roots.contains(&(db, root.root_publish.through.0, root.root_publish.root)),
            rtdb_fold_persisted::placed_roots::ColdRoot::Fork(_) | rtdb_fold_persisted::placed_roots::ColdRoot::Empty { .. } => true,
        })
    }

    /// The objects `db`'s log names beyond its newest root, settling the entries a root reaches.
    async fn unrooted(&self, db: Uuid) -> Result<BTreeSet<ObjectKey>> {
        let store = self.storage.store().as_ref();
        let registered = read_registry(store, db).await?
            .and_then(|registry| registry.live.iter().map(|(through, _)| *through).max());
        let cut = rtdb_fold_persisted::placed_roots::newest_root(store, db).await?.map(|root| root.root_publish.through.0);
        let newest = registered.max(cut);
        let entries = rtdb_unit_store::unrooted::entries(store, db).await?;
        if let Some(through) = newest && entries.iter().any(|entry| entry.at <= through) {
            rtdb_unit_store::unrooted::settle(store, db, through).await?;
        }
        let mut kept = BTreeSet::new();
        for entry in entries.iter().filter(|entry| newest.is_none_or(|through| entry.at > through)) {
            for object in &entry.objects {
                kept.insert(ObjectKey::new(object.clone())?);
            }
        }
        Ok(kept)
    }

    /// Collects the disposed `db_id`, for the node its `dispose` item fires on: carries out its retirement records, the
    /// last of which retires everything its roots reached, deletes what it uploaded that nothing reaches, and once no
    /// fork child needs one of its pins sweeps its own prefixes, keeping what a member of its lineage still reaches.
    /// Its lineage manifest stays while it has fork children, which the last of them removes.
    /// An id with no tombstone, no root object and no release is `Gone`: its disposal finished, the tombstone last.
    pub async fn collect_disposed(&self, db_id: Uuid) -> Result<DisposalProgress> {
        match disposal(self.storage.store().as_ref(), db_id).await? {
            Disposal::Disposing => Ok(self.dispose_pass(db_id).await?.1),
            Disposal::Absent => Ok(DisposalProgress::Gone),
            Disposal::Undisposed => Err(Anomaly::incorrect("rtdb/not-disposed", "The database id is not disposed")),
        }
    }

    async fn dispose_pass(&self, db_id: Uuid) -> Result<(Collected, DisposalProgress)> {
        let status = self.collect_disposal(db_id).await?;
        self.storage.observe_reclaim_bytes_held_unknown(db_id, status.0.bytes_held_unknown);
        Ok(status)
    }

    async fn collect_disposal(&self, db_id: Uuid) -> Result<(Collected, DisposalProgress)> {
        let store = self.storage.store().as_ref();
        self.discharge_before_disposal(db_id).await?;
        // The deadline worker must observe or fence every admitted upload before we delete objects or their tags.
        if self.storage.fork_staging(rtdb_store::directory::Db(db_id))?.has_writers().await? {
            return Ok((Collected::default(), DisposalProgress::Remaining { until: self.next_disposal_pass() }));
        }
        self.finish_disposal(db_id).await?;
        let mut family = Reachability::of(self, db_id).await?;
        let mut evidence = self.collection_evidence(db_id, None).await?;
        let mut collected = self.settle_records(&mut family, &mut evidence, db_id, retirements::pending(store, db_id).await?, false).await?;
        collected.deleted += self.collect_orphans(&mut family, &mut evidence, db_id, None).await?;
        collected.bytes_held_unknown = evidence.bytes_held_unknown();
        if collected.pending > 0
            && !self.certified_leaf_birth_release(&mut family, &mut evidence, db_id, &mut collected).await?
        {
            // The disposal record waits on the objects a live database still reaches, condemned ones among them.
            let kept: Vec<ObjectKey> = retirements::pending(store, db_id).await?.into_iter()
                .filter(|(_, record)| record.at == retirements::DISPOSED_AT)
                .map(|(_, record)| record.retired()).collect::<Result<Vec<_>>>()?.into_iter().flatten().collect();
            let (condemned, incidents) = self.condemned_kept(&mut family, db_id, kept).await?;
            if !incidents.is_empty() {
                return Err(super::erasure::ErasureIncident::failure(&incidents));
            }
            let until = condemned.map_or_else(|| self.next_disposal_pass(), |condemned| condemned.min(self.next_disposal_pass()));
            return Ok((collected, DisposalProgress::Remaining { until }));
        }
        if let Some(until) = self.disposal_pending(db_id).await? {
            return Ok((collected, DisposalProgress::Remaining { until }));
        }
        let swept = self.sweep_disposed(&mut family, &mut evidence, db_id).await?;
        collected.deleted += swept.deleted;
        collected.bytes_held_unknown = evidence.bytes_held_unknown();
        if !swept.incidents.is_empty() {
            return Err(super::erasure::ErasureIncident::failure(&swept.incidents));
        }
        if !swept.gone {
            let until = swept.condemned.map_or_else(|| self.next_disposal_pass(), |condemned| condemned.min(self.next_disposal_pass()));
            return Ok((collected, DisposalProgress::Remaining { until }));
        }
        let parent = DisposalTombstone::read(store, db_id).await?.first().and_then(DisposalTombstone::parent);
        let (deleted, progress) = self.forget_ended(db_id).await?;
        collected.deleted += deleted;
        let mut ancestor = parent;
        while let Some(live) = ancestor {
            if disposal(store, live).await? == Disposal::Undisposed && !released(store, live).await? {
                collected.deleted += self.collect_retired(live, None, None).await?.deleted;
            }
            ancestor = rtdb_unit_store::crypt::lineage::lineage(store, live).await?.parent();
        }
        Ok((collected, progress))
    }

    /// Two-phase birth release for a disposed leaf: once disposal is certified, no child or open fork edge remains
    /// under `db_id`, its root registry has drained, and every still-stored object left in its pending retirement
    /// records is covered by its incoming birth catalog, its own prefixes may be swept and `forget_ended` may release
    /// the birth reference. Objects shared with any remaining reader stay referenced by that reader or the birth owner.
    async fn certified_leaf_birth_release(
        &self, family: &mut Reachability<'_>, evidence: &mut CollectionEvidence<'_>, db_id: Uuid, collected: &mut Collected,
    ) -> Result<bool> {
        let store = self.storage.store().as_ref();
        let incoming = lineage::incoming_birth_catalog(store, db_id).await?;
        let check = rtdb_reclaim::collection::BirthReleaseCheck {
            certified_disposal: matches!(evidence.decision, RemovalDecision::Disposed),
            has_lineage_holds: self.has_lineage_holds(db_id).await?,
            has_pending_registry: self.disposal_pending(db_id).await?.is_some(),
            has_incoming_birth: incoming.is_some(),
        };
        if !check.ready() {
            return Ok(false);
        }
        let Some((owner, (at, digest))) = incoming else { return Ok(false) };
        let retry = self.settle_records(family, evidence, db_id, retirements::pending(store, db_id).await?, false).await?;
        collected.deleted += retry.deleted;
        collected.pending = retry.pending;
        collected.bytes_held_unknown = evidence.bytes_held_unknown();
        if collected.pending == 0 {
            return Ok(true);
        }
        let mut kept = Vec::new();
        for (_, record) in retirements::pending(store, db_id).await? {
            let recorded = record.retired()?;
            let expanded = super::erasure::with_successors(store, self.storage.units(), recorded).await?;
            for key in expanded {
                match store.head_fresh(&key).await {
                    Ok(_) | Err(rtdb_store::error::Error::InvalidRange { .. } | rtdb_store::error::Error::CorruptUnit { .. }) => kept.push(key),
                    Err(rtdb_store::error::Error::MissingObject(_)) => {}
                    Err(error) => return Err(error.into()),
                }
            }
        }
        rtdb_reclaim::collection::kept_covered_by_birth(&mut family.probes, (owner, at, digest), &kept).await
    }

    /// Writes the last retirement record of `db_id`, about to be disposed, at [`retirements::DISPOSED_AT`]: everything its
    /// own current roots reach and every object its log names beyond them. Written before its tombstone, while its roots
    /// are registered and its root objects stored, so nothing the record names has gone yet; a repeat finds it pending.
    pub(crate) async fn record_disposal(&self, db_id: Uuid) -> Result<()> {
        if !retirements::pending(self.storage.store().as_ref(), db_id).await?.iter().any(|(_, record)| record.at == retirements::DISPOSED_AT) {
            self.write_disposal_record(db_id).await?;
        }
        Ok(())
    }

    async fn write_disposal_record(&self, db_id: Uuid) -> Result<()> {
        let retired = self.ended_reach(db_id).await?;
        let record = Retirement::new(retirements::DISPOSED_AT, [0; 32], retired, BTreeSet::new());
        retirements::record(self.storage.store().as_ref(), db_id, &record).await
    }

    /// Everything the ended `db_id`'s own current roots reach, and every object its log names beyond them.
    async fn ended_reach(&self, db_id: Uuid) -> Result<BTreeSet<ObjectKey>> {
        let store = self.storage.store().as_ref();
        let mut roots: BTreeSet<(u64, [u8; 32])> = BTreeSet::new();
        if let Some(registry) = read_registry(store, db_id).await? {
            roots.extend(registry.live.iter().copied());
        }
        if let Some(root) = rtdb_fold_persisted::placed_roots::newest_root(store, db_id).await? {
            roots.insert((root.root_publish.through.0, root.root_publish.root));
        }
        let mut retired = BTreeSet::new();
        let refs: Vec<DbRoot> = roots.iter().map(|(through, digest)| db_root(db_id, *through, *digest)).collect();
        self.reach(&refs, &mut retired).await?;
        for entry in rtdb_unit_store::unrooted::entries(store, db_id).await? {
            for object in entry.objects {
                retired.insert(ObjectKey::new(object)?);
            }
        }
        Ok(retired)
    }

    /// Releases the roots of the database `lost` witnesses lost, then runs its collection pass; repeatable.
    ///
    /// - Refuses [`LOSS_SUCCESSOR_UNROOTED`] until the successor its `End` names has a registered root of its own.
    /// - Settles what it owes exactly as a disposal does first: refuses
    ///   [`DISPOSAL_AWAITS_DESTROY`](super::erasure::DISPOSAL_AWAITS_DESTROY) while it owes a custody key destroy
    ///   and [`DISPOSAL_AWAITS_RESOLUTION`](super::erasure::DISPOSAL_AWAITS_RESOLUTION) while a predicate erase
    ///   scoped to it is unresolved, each raising its incident within the deadline margin.
    /// - The release writes one retirement record at [`retirements::DISPOSED_AT`] (everything its roots reach, what its
    ///   log names beyond them, and its root objects), marks the database released and deregisters its roots, keeping
    ///   the pins a fork child still needs; a retry after the marker deregisters them again before it collects.
    ///   The record settles by reachability. Once no child or fork edge remains, disposal takes the prefixes and marker.
    pub async fn release_lost(&self, lost: rtdb_log::lost_end::LostEnd) -> Result<Collected> {
        let store = self.storage.store().as_ref();
        let db_id = lost.db();
        match disposal(store, db_id).await? {
            Disposal::Absent => return Ok(Collected::default()),
            Disposal::Disposing => return Ok(self.dispose_pass(db_id).await?.0),
            Disposal::Undisposed => {}
        }
        if !released(store, db_id).await? {
            let rooted = SuccessorRooted::read(store, lost).await?;
            self.discharge_before_disposal(db_id).await?;
            super::erasure::plan::ErasePlan::over(self.storage).resolve_before_disposal(lost.into()).await?;
            self.certify_loss_disposal(lost).await?;
            self.release(rooted).await?;
        } else {
            self.finish_disposal(db_id).await?;
        }
        self.collect_after_head(db_id, true, None, None).await
    }

    /// Releases the predecessor before disposing of the successor named by its loss decision.
    /// A checked drop suffices here because the successor can no longer publish a root.
    pub async fn release_lost_to_dropped(
        &self, lost: rtdb_log::lost_end::LostEnd, dropped: rtdb_store::directory::log_ended::LogEnded,
    ) -> Result<()> {
        let store = self.storage.store().as_ref();
        let db_id = lost.db();
        if lost.successor() != dropped.db() || released(store, db_id).await? || disposal(store, db_id).await? != Disposal::Undisposed {
            return Ok(());
        }
        self.discharge_before_disposal(db_id).await?;
        super::erasure::plan::ErasePlan::over(self.storage).resolve_before_disposal(lost.into()).await?;
        self.certify_loss_disposal(lost).await?;
        self.record_loss_release(db_id).await
    }

    async fn certify_loss_disposal(&self, lost: rtdb_log::lost_end::LostEnd) -> Result<()> {
        let checkpoint = rtdb_fold_persisted::placed_roots::newest_root(self.storage.store().as_ref(), lost.db()).await?
            .map(|root| (root.root_publish.through.0, root.root_publish.root));
        match self.storage.placed_reclaim(lost.db())?.authorize_disposal(lost.into(), checkpoint).await {
            Err(error) if error.code == "rtdb.storage/reclaim-uncertified" => Ok(()),
            result => result,
        }
    }

    async fn release(&self, rooted: SuccessorRooted) -> Result<()> {
        self.record_loss_release(rooted.lost).await
    }

    /// The final record cannot settle before the marker is written, since until then the lost database's newest root is
    /// current, so a release that stops before the marker is repeated whole and finds its record already written; one
    /// that stops after it resumes at [`Self::finish_disposal`].
    async fn record_loss_release(&self, db_id: Uuid) -> Result<()> {
        let store = self.storage.store().as_ref();
        if !retirements::pending(store, db_id).await?.iter().any(|(_, record)| record.at == retirements::DISPOSED_AT) {
            let mut retired = self.ended_reach(db_id).await?;
            retired.extend(rtdb_fold_persisted::placed_roots::root_objects(store, db_id).await?.into_iter().map(|(key, _)| key));
            retirements::record(store, db_id, &Retirement::new(retirements::DISPOSED_AT, [0; 32], retired, BTreeSet::new())).await?;
        }
        loss_released(db_id)?.write(store, Bytes::new()).await?;
        self.finish_disposal(db_id).await
    }

    /// The database `db` succeeds as its declared-loss successor, as `db`'s lineage manifest records its birth.
    pub async fn lost_predecessor(&self, db: Uuid) -> Result<Option<Uuid>> {
        Ok(rtdb_unit_store::crypt::lineage::lineage(self.storage.store().as_ref(), db).await?.born_of
            .filter(|parent| parent.birth == rtdb_unit_store::crypt::lineage::Birth::DeclaredLoss).map(|parent| parent.database))
    }

    fn next_disposal_pass(&self) -> Timestamp {
        Timestamp((self.storage.options().clock)().0.saturating_add(micros(self.storage.options().disposal_pace)))
    }

    /// When to look at the disposed `db_id`'s registry again, or `None` once it has gone: it stays while a disposal is
    /// still deregistering its live roots or a fork child still needs a pin.
    async fn disposal_pending(&self, db_id: Uuid) -> Result<Option<Timestamp>> {
        let store = self.storage.store().as_ref();
        let Some(current) = read_registry(store, db_id).await? else { return Ok(None) };
        if current.live.is_empty() && current.pins.is_empty() {
            registry(db_id).remove(store).await?;
            return Ok(None);
        }
        Ok(Some(self.next_disposal_pass()))
    }

    async fn has_lineage_holds(&self, database: Uuid) -> Result<bool> {
        let store = self.storage.store().as_ref();
        let manifest = lineage::lineage(store, database).await?;
        Ok(manifest.has_live_children() || !manifest.edges.is_empty())
    }

    /// Deletes what lies under the ended `db_id`'s own prefixes and no current root of its lineage reaches,
    /// re-checking before each deletion that its tombstone still stands.
    ///
    /// A file an erase condemned that a live database still reaches is kept, and the sweep reports the earliest such
    /// erase's `erase_by` so that the next pass runs by then (IDEAL §7 Disposal). Past it, each such file raises an
    /// [`super::erasure::ErasureIncident::ReachedPastDeadline`] naming the live database that reaches it.
    async fn sweep_disposed(&self, family: &mut Reachability<'_>, evidence: &mut CollectionEvidence<'_>, db_id: Uuid) -> Result<Swept> {
        let store = self.storage.store().as_ref();
        let database_id: String = rtdb_fold_persisted::pages::database_id(db_id).0.iter().map(|byte| format!("{byte:02x}")).collect();
        let mut prefixes = vec![
            format!("{PAGES}/{database_id}"), format!("~rtdb-v1/{}", db_id.simple()), format!("db/{db_id}"),
            rtdb_unit_store::unrooted::manifest_prefix(db_id),
            rtdb_unit_store::upload_tags::prefix(db_id), retirements::records_prefix(db_id), retirement_seals::seals_prefix(db_id),
            rtdb_unit_store::receipt_seals::prefix(self.storage.domain_name(), db_id),
        ];
        // A descendant reads `db_id`'s erase ledger by reference and follows the successors that name its patches; every
        // descendant hangs under a fork child that the lineage manifest still lists.
        let ledger_kept = self.has_lineage_holds(db_id).await?;
        if !ledger_kept {
            prefixes.extend(super::erase_progress::prefixes(self.storage.domain_name(), db_id));
            prefixes.push(super::erasure::patch_prefix(self.storage.domain_name(), db_id));
        }
        let mut listed = Vec::new();
        for prefix in prefixes {
            listed.extend(store.list(Some(&ObjectKey::new(prefix)?)).await?.into_iter().map(|object| object.key));
        }
        let seals: BTreeMap<ObjectKey, UnitSeal> = self.seals_of(&listed).await?.into_iter().collect();
        let (mut deleted, mut kept) = (Vec::new(), ledger_kept || matches!(evidence.decision, RemovalDecision::Unknown));
        let mut reached = Vec::new();
        for key in listed {
            family.refresh(db_id).await?;
            if family.reader(db_id, &key, Readers::Any).await?.is_some() {
                kept = true;
                reached.push(key);
                continue;
            }
            if !rtdb_unit_store::disposal::disposed(store, db_id).await? {
                return Err(Anomaly::fault("rtdb/not-disposed", "A disposed database id is no longer marked disposed"));
            }
            if !evidence.permits_removal(&key).await? { continue; }
            let punctured = self.puncture_then_delete(family, db_id, &key, seals.get(&key).copied()).await?;
            deleted.push((key, punctured));
        }
        let count = deleted.len();
        self.puncture_retired(db_id, &deleted, BTreeSet::new()).await?;
        let gone = !kept && registry(db_id).read(store).await?.bytes.is_none();
        let (condemned, incidents) = self.condemned_kept(family, db_id, reached).await?;
        Ok(Swept { deleted: count, gone, condemned, incidents })
    }

    /// Of `keys`, which the disposed `db_id` keeps for the live databases that reach them, the earliest `erase_by` of an
    /// erase that condemned one, and a raised [`super::erasure::ErasureIncident::ReachedPastDeadline`] for each a live database
    /// still reaches past it.
    async fn condemned_kept(&self, family: &mut Reachability<'_>, db_id: Uuid, keys: Vec<ObjectKey>)
        -> Result<(Option<Timestamp>, Vec<super::erasure::ErasureIncident>)>
    {
        let store = self.storage.store().as_ref();
        let (mut condemned, mut incidents) = (None::<Timestamp>, Vec::new());
        // Asked once, and only once a condemned file is still reached. With no witness nothing is judged past its
        // deadline: the file is kept, so the next pass, which runs by the earliest `erase_by`, judges it again.
        let mut witnessed: Option<Option<Timestamp>> = None;
        for key in keys {
            if self.seal_of(&key).await?.is_none() { continue; }
            family.refresh(db_id).await?;
            if family.reader(db_id, &key, Readers::Any).await?.is_none() { continue; }
            let Some(erase_by) = super::erasure::condemned_until(store, self.storage.units(), self.storage.domain_name(), &key).await? else { continue };
            let lower = match witnessed {
                Some(lower) => lower,
                None => *witnessed.insert(self.witnessed_lower(db_id).await),
            };
            if lower.is_none() {
                tracing::warn!(database = %db_id, object = %key,
                    "No keeper witness judges whether a condemned file is reached past its erase_by; the next pass judges it");
            }
            if lower.is_some_and(|lower| lower > erase_by)
                && let Some(reader) = family.reader(db_id, &key, Readers::Live).await?
            {
                let incident = super::erasure::ErasureIncident::ReachedPastDeadline { object: key.clone(), erase_by, reader };
                incident.raise();
                incidents.push(incident);
            }
            condemned = Some(condemned.map_or(erase_by, |until| until.min(erase_by)));
        }
        Ok((condemned, incidents))
    }

    /// Unlinks a swept leaf. The tombstone retains its parent for a retry of the predecessor's collection.
    pub(crate) async fn forget_ended(&self, db_id: Uuid) -> Result<(usize, DisposalProgress)> {
        let store = self.storage.store().as_ref();
        let tombstones = DisposalTombstone::read(store, db_id).await?;
        let Some(tombstone) = tombstones.first() else { return Ok((0, DisposalProgress::Gone)) };
        let lineage = lineage::lineage(store, db_id).await?;
        if lineage.has_live_children() || !lineage.edges.is_empty() {
            return Ok((0, DisposalProgress::Remaining { until: self.next_disposal_pass() }));
        }
        let reference = lineage::incoming_birth_catalog(store, db_id).await?;
        let parent = tombstone.parent();
        if parent.is_none() {
            self.discharge_family_destroys(db_id).await?;
            self.refuse_while_owed(db_id, db_id, None).await?;
            if lineage_secrets::is_founder(store, db_id).await? {
                self.storage.families().destroy(db_id).await?;
            }
        } else {
            self.discharge_before_disposal(db_id).await?;
        }
        if let Some(parent) = parent {
            lineage::forget_child(store, parent, db_id).await?;
        }
        lineage_secrets::forget_birth(store, db_id).await?;
        if let Some((owner, _)) = reference {
            lineage::release_birth_root(store, owner, db_id).await?;
        }
        let mut deleted = 0;
        if let Some(parent) = parent && (released(store, parent).await? || disposed(store, parent).await?) {
            deleted += Box::pin(self.collect_after_head(parent, true, None, None)).await?.deleted;
            if !lineage::lineage(store, parent).await?.has_live_children()
                && (released(store, parent).await? || disposed(store, parent).await?)
            {
                return Ok((deleted, DisposalProgress::Remaining { until: self.next_disposal_pass() }));
            }
        }
        lineage::remove(store, db_id).await?;
        if let Some(parent) = parent {
            forget_left_child(store, parent, db_id).await?;
        } else {
            forget_tombstones(store, db_id, tombstones).await?;
        }
        Ok((deleted, DisposalProgress::Gone))
    }

    /// Deregisters the disposed or released `db_id`'s roots, keeping only the pins a fork child still needs, then deletes
    /// the tombstone of each released child that has left the lineage.
    pub(crate) async fn finish_disposal(&self, db_id: Uuid) -> Result<()> {
        let prefix = format!("released-pins/{}", db_id.simple());
        self.deregister_disposal_roots(db_id, &prefix).await?;
        let store = self.storage.store().as_ref();
        let current = read_registry(store, db_id).await?;
        for intent in store.list(Some(&ObjectKey::new(format!("collection/{prefix}"))?)).await? {
            let child = intent.key.as_str().rsplit('/').next().and_then(|id| Uuid::parse_str(id).ok())
                .ok_or_else(|| Anomaly::fault("rtdb/released-pin", "A pin release has a malformed child id"))?;
            if current.as_ref().is_some_and(|registry| registry.pins.iter().any(|pin| pin.child == child)) {
                continue;
            }
            forget_left_child(store, db_id, child).await?;
            delete_missing_ok(store, &intent.key).await?;
        }
        Ok(())
    }

    pub(crate) async fn deregister_disposal_roots(&self, db_id: Uuid, prefix: &str) -> Result<()> {
        let store = self.storage.store().as_ref();
        if let Some(current) = read_registry(store, db_id).await? {
            let mut released = Vec::new();
            for pin in &current.pins {
                if disposed(store, pin.child).await? || has_registered_root(store, pin.child).await? {
                    Passthrough::collection(&format!("{prefix}/{}", pin.child.simple()))?.write(store, Bytes::new()).await?;
                    released.push(pin.clone());
                }
            }
            if !current.live.is_empty() || !released.is_empty() {
                deregister_roots(store, db_id, &released).await?;
            }
        }

        Ok(())
    }

    /// The pages and published files each root reaches.
    async fn reach(&self, roots: &[DbRoot], reachable: &mut BTreeSet<ObjectKey>) -> Result<()> {
        self.reach_catalogs(roots, reachable, false).await
    }

    async fn reach_catalogs(&self, roots: &[DbRoot], reachable: &mut BTreeSet<ObjectKey>, historical: bool) -> Result<()> {
        let cache = crate::erasure_writer::page_cache(self.storage.options().cache_bytes, &self.storage.options().memory);
        for DbRoot { db, root } in roots {
            let names = self.storage.object_names(*db).await?;
            let pages = reachable_pages(*root, self.storage.store().clone(), names.clone(), Arc::clone(&cache));
            futures::pin_mut!(pages);
            while let Some(key) = pages.next().await {
                reachable.insert(key?);
            }
            let files = BoundedCatalog::reachable_files(*root, self.storage.store().clone(), names, &cache).await?;
            for descriptor in files {
                for name in descriptor.object_names() {
                    reachable.insert(ObjectKey::new(rtdb_columnar::object_keys::published_object_key(name)?)?);
                }
                reachable.extend(super::erasure::successor_objects(self.storage.store().as_ref(), self.storage.units(), &descriptor, historical).await?);
            }
        }
        Ok(())
    }

    /// Counts retirement records and upload tags for one database and audits its own storage prefixes.
    pub async fn audit(&self, db: Uuid) -> Result<Audit> {
        let store = self.storage.store().as_ref();
        let mut audit = Audit { members: BTreeSet::from([db]), ..Audit::default() };
        let retirements = retirements::pending(store, db).await?.len();
        if retirements > 0 { audit.retirements.insert(db, retirements); }
        let tags = rtdb_unit_store::upload_tags::of(store, db).await?;
        if !tags.is_empty() { audit.tagged.insert(db, tags.len()); }
        audit.disposed = usize::from(disposed(store, db).await?);
        let allocations = tags.keys().filter_map(allocation_prefix).collect();
        (audit.strays, audit.unreadable) = self.strays(db, allocations).await?;
        Ok(audit)
    }

    /// Looks for strays under the database's page prefix and allocations identified by its own upload tags.
    async fn strays(&self, db: Uuid, mut prefixes: BTreeSet<String>) -> Result<(Vec<ObjectKey>, BTreeSet<Uuid>)> {
        let store = self.storage.store().as_ref();
        let members = BTreeSet::from([db]);
        let (first, unreadable) = self.accounted(&members).await;
        if !unreadable.is_empty() {
            return Ok((Vec::new(), unreadable));
        }
        let (_, roots) = first;
        let mut reach = BTreeSet::new();
        let mut walked = BTreeSet::new();
        let mut unreadable = BTreeSet::new();
        for root @ (db, through, digest) in roots {
            if self.reach(&[db_root(db, through, digest)], &mut reach).await.is_err() { unreadable.insert(db); }
            walked.insert(root);
        }
        if !unreadable.is_empty() {
            return Ok((Vec::new(), unreadable));
        }
        let database_id: String = rtdb_fold_persisted::pages::database_id(db).0.iter().map(|byte| format!("{byte:02x}")).collect();
        prefixes.insert(format!("{PAGES}/{database_id}"));
        let mut candidates = BTreeSet::new();
        for prefix in prefixes {
            candidates.extend(store.list(Some(&ObjectKey::new(prefix)?)).await?.into_iter().map(|object| object.key));
        }
        let (again, unreadable) = self.accounted(&members).await;
        if !unreadable.is_empty() {
            return Ok((Vec::new(), unreadable));
        }
        let (accounted, roots) = again;
        candidates.retain(|key| !accounted.contains(key) && !reach.contains(key));
        for (db, through, digest) in roots.into_iter().filter(|root| !walked.contains(root)) {
            if candidates.is_empty() { break; }
            if self.reach(&[db_root(db, through, digest)], &mut reach).await.is_err() {
                return Ok((Vec::new(), BTreeSet::from([db])));
            }
            candidates.retain(|key| !reach.contains(key));
        }
        let mut strays = Vec::new();
        for key in candidates {
            match store.head_fresh(&key).await {
                // A sealed family's head reads the unit header, so an object that is no unit is present but corrupt.
                Ok(_) | Err(rtdb_store::error::Error::InvalidRange { .. } | rtdb_store::error::Error::CorruptUnit { .. }) => strays.push(key),
                Err(rtdb_store::error::Error::MissingObject(_)) => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok((strays, BTreeSet::new()))
    }

    /// What `members`' upload tags, retirement records and `unrooted` entries name, and their current roots; or the
    /// members whose state could not be read.
    async fn accounted(&self, members: &BTreeSet<Uuid>) -> ((BTreeSet<ObjectKey>, BTreeSet<CatalogRoot>), BTreeSet<Uuid>) {
        let store = self.storage.store().as_ref();
        let (mut accounted, mut roots, mut unreadable) = (BTreeSet::new(), BTreeSet::new(), BTreeSet::new());
        for db in members.iter().copied() {
            let read: Result<()> = async {
                accounted.extend(rtdb_unit_store::upload_tags::of(store, db).await?.into_keys());
                for (_, record) in retirements::pending(store, db).await? {
                    accounted.extend(record.retired()?.into_iter().chain(record.added()?));
                }
                for entry in rtdb_unit_store::unrooted::entries(store, db).await? {
                    for object in entry.objects { accounted.insert(ObjectKey::new(object)?); }
                }
                roots.extend(current_roots(store, db, disposed(store, db).await?).await?);
                let mut probes = BranchProbes::new(self.storage);
                for (_, root) in probes.outgoing(db).await? {
                    accounted.extend(probes.pages(root).await?.iter().cloned());
                }
                Ok(())
            }.await;
            if read.is_err() { unreadable.insert(db); }
        }
        ((accounted, roots), unreadable)
    }
}

/// The `~objects/<allocation>` prefix `key` lies under, if it is a published object.
fn allocation_prefix(key: &ObjectKey) -> Option<String> {
    let mut parts = key.as_str().splitn(3, '/');
    match (parts.next(), parts.next(), parts.next()) {
        (Some(OBJECTS), Some(allocation), Some(_)) => Some(format!("{OBJECTS}/{allocation}")),
        _ => None,
    }
}


#[cfg(test)]
mod tests;
