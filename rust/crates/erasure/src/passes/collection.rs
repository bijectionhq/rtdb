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
use crate::storage::{DisposalStep, ErasureStorage};

use rtdb_store::ObjectRead;
use super::reach::{BirthEdges, CatalogRoot};
use rtdb_reclaim::{
    BirthReference, ClaimEvidence, ClaimantKind, Claims, Coverage, ReferenceReaders, KeepReason, MissingEvidence, ReachEvidence,
    ReachReaders, RemovalDecision, RootSet,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    future::ready,
    sync::Arc,
    time::Duration,
};

use bytes::Bytes;
use logkeeper_contract::{Head, Lsn, Versioned};
use futures::StreamExt;
use rtdb_fold_persisted::catalog::{BoundedCatalog, PageCache, Successors, reachable_index_pages, reachable_pages};
use rtdb_blob::key::ObjectKey;
use rtdb_blob::error::Error as StorageError;
use rtdb_unit_store::keyrings::KeyringRegions;
use rtdb_unit_store::passthrough::Passthrough;
use rtdb_unit_store::unit_store::UnitStore;
use {rtdb_value::{error::{Anomaly, BusyKind, FaultKind, IncorrectKind, Kind, Result}, timestamp::Timestamp}, rtdb_value::object::ObjectRef, rtdb_keys::names::KeyringId, rtdb_keys::names::UnitSeal};
use rtdb_log::{DatabaseLog, KeeperTime, restorable_floor::RestorableFloor};
use uuid::Uuid;

use super::{collector::Collector, erasure::{LineageScope, LineageSuccessors}};
use rtdb_unit_store::reclaim_ledger::{Claim, Claimant, CollectionRecords, DisposalEnd, DisposalSettled, FinalRetirement, RegisteredRoot, Retirement, RootRegister, Tombstone};
use rtdb_unit_store::crypt::{lineage::{self, REACH_ENTRIES, reach_limit}, lineage_secrets};
use rtdb_fold_persisted::catalog::roots::FollowedSuccessors;

pub(crate) mod coverage;
pub(crate) mod loss;
mod retirement_seals;
mod root_objects;
mod history_floor;
mod erase_retirement;
mod disposed_log;

pub use history_floor::ShardCollectionEvidence;
pub use erase_retirement::SignedLineageFloor;

pub use loss::LossReleaseRefusal;
use loss::SuccessorRooted;

use rtdb_fold_persisted::catalog::root_ref;


const PAGES: &str = "catalog";
const OBJECTS: &str = "~objects";

#[derive(Clone, Copy)]
enum KeyringCollection {
    UploadClaim,
    RecordedRetirement,
    PuncturedObjects,
}

fn require_regional_collection(ring: KeyringId, collection: KeyringCollection, regions: KeyringRegions) -> Result<()> {
    let key = || format!("keyring {}", rtdb_unit_store::reclaim_ledger::hex(&ring.keyring));
    match (collection, regions) {
        (_, KeyringRegions::Retired)
        | (KeyringCollection::UploadClaim, KeyringRegions::Absent)
        | (KeyringCollection::PuncturedObjects, KeyringRegions::Live) => Ok(()),
        (_, KeyringRegions::Absent) => Err(StorageError::UnitKeyMissing { key: key() }.into()),
        (_, KeyringRegions::Behind) => Err(StorageError::Remote {
            key: key(),
            message: "The recovery region has not settled the keyring's collection".into(),
        }.into()),
        (_, KeyringRegions::Live) => Err(StorageError::Remote {
            key: key(),
            message: "The keyring became live during collection and must be read again".into(),
        }.into()),
    }
}

/// What one collection pass of a database did.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Collected {
    pub deleted: usize,
    /// Retirement records and orphaned uploads a later event has to come back for.
    pub pending: usize,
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
    /// The permanent completion record, after its last segment key lease has expired.
    Gone(DisposalSettled),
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

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Disposal {
    Undisposed,
    Disposing,
    Absent,
}

pub(crate) async fn disposal(store: &UnitStore, db_id: Uuid) -> Result<Disposal> {
    let records = CollectionRecords::new(store);
    if records.is_disposed(db_id).await? {
        return Ok(Disposal::Disposing);
    }
    let rooted = !store.list(Some(&rtdb_fold_persisted::durable_roots::roots_prefix_key(db_id)?)).await?.is_empty();
    Ok(if rooted || records.has_final_retirement(db_id).await? { Disposal::Undisposed } else { Disposal::Absent })
}

pub struct Reclamation<'a> {
    storage: &'a ErasureStorage,
    time: KeeperTime,
    retirement: Option<&'a rtdb_keys::KeyRetirement>,
}

/// The erasure band's passive collection and disposal executor over the asking domain,
/// holding Pass L's non-`Clone` [`rtdb_keys::KeyRetirement`] capability by value for disposal key-series destruction.
/// Objects are retired through the [`ErasureStorage`] each pass runs over, which holds the domain's object retirement.
pub struct ByReachability {
    retirement: Option<rtdb_keys::KeyRetirement>,
    /// Each database's physical removal against its deadlines, which the domain's removal job writes and its writers read.
    behind: Arc<rtdb_fold_persisted::catalog::ErasureBehindRegistry>,
}

impl ByReachability {
    /// Production disposer/collector holding the key service's sole retirement capability by value (Pass D X13-p).
    pub fn new(retirement: rtdb_keys::KeyRetirement) -> Self {
        Self { retirement: Some(retirement), behind: Arc::default() }
    }

    /// An executor that destroys no database key series: a compaction worker's successor source, or a test fixture.
    pub fn without_retirement() -> Self {
        Self { retirement: None, behind: Arc::default() }
    }

    /// The standing of every database's physical removal, shared with the domain's removal job (SHARD-v2 §5.1 K11).
    pub fn behind(&self) -> &Arc<rtdb_fold_persisted::catalog::ErasureBehindRegistry> { &self.behind }

    pub async fn dispose(&self, storage: &ErasureStorage, pool: &rtdb_log::PoolLog, ended: rtdb_log::ended::LogEnded) -> Result<DisposalStep> {
        let log = pool.database(ended.db());
        let time = KeeperTime::new(&log);
        let reclamation = Reclamation::over(storage, time.clone()).with_retirement_opt(self.retirement.as_ref());
        let collector = Collector::over(storage, time);
        if let Some(until) = collector.retained_disposal_until(ended).await {
            return Ok(DisposalStep::Remaining { until });
        }
        let disposed = async {
            if let Some(predecessor) = reclamation.lost_predecessor(ended.db()).await?
                && let Some(lost) = pool.lost_end(predecessor).await?
            {
                reclamation.release_lost_to_dropped(lost, ended).await?;
            }
            let stored = disposal(storage.store().as_ref(), ended.db()).await?;
            collector.drive_disposal(&log, ended, stored, self.retirement.as_ref()).await
        }.await;
        match disposed {
            Ok(progress) => Ok(match progress {
                DisposalProgress::Gone(_) => DisposalStep::Gone,
                DisposalProgress::Remaining { until } => DisposalStep::Remaining { until },
            }),
            Err(error) if error.is(&Kind::Busy(BusyKind::UncertifiedCoverage)) => {
                Ok(DisposalStep::Deferred)
            }
            Err(error) if matches!(error.kind, Kind::Incorrect(IncorrectKind::NotDisposed) | Kind::Fault(FaultKind::DisposedMarkLost)) => {
                Ok(DisposalStep::Deferred)
            }
            Err(error) => Err(error),
        }
    }

    /// Fires the database's retained collection work and audits that same database.
    pub async fn collect_parked(&self, storage: &ErasureStorage, pool: &rtdb_log::PoolLog, db: Uuid) -> Result<Collected> {
        let log = pool.database(db);
        let reclamation = Reclamation::over(storage, KeeperTime::new(&log)).with_retirement_opt(self.retirement.as_ref());
        let mut collected = reclamation.collect_db(&log).await?;
        match reclamation.audit(db).await {
            Ok(audit) => report(storage.domain().as_str(), db, &audit),
            Err(error) => tracing::warn!(domain = storage.domain().as_str(), database = %db,
                code = %error.code.name, "A collection audit failed"),
        }
        let Some(lost) = reclamation.lost_predecessor(db).await? else { return Ok(collected) };
        let Some(ended) = pool.lost_end(lost).await? else { return Ok(collected) };
        match reclamation.release_lost(ended).await {
            Ok(predecessor) => {
                collected.deleted += predecessor.deleted;
                collected.pending += predecessor.pending;
            }
            Err(LossReleaseRefusal::Await(
                rtdb_reclaim::AwaitReason::SuccessorUnrooted { .. } | rtdb_reclaim::AwaitReason::UncertifiedCoverage,
            )) => collected.pending += 1,
            Err(error) => return Err(error.into_anomaly(lost)),
        }
        Ok(collected)
    }

    pub async fn close_fork_edge(&self, storage: &ErasureStorage, parent: &DatabaseLog, child: Uuid) -> Result<()> {
        Reclamation::over(storage, KeeperTime::new(parent)).with_retirement_opt(self.retirement.as_ref()).close_fork_edge(parent, child).await
    }

    pub async fn page_unfinished_drop(&self, storage: &ErasureStorage, time: &KeeperTime, db: Uuid, deadline: Option<Timestamp>) {
        Collector::over(storage, time.clone()).page_unfinished_drop(db, deadline).await;
    }

    pub async fn page_unread_suspension(&self, storage: &ErasureStorage, time: &KeeperTime, db: Uuid, end: u64, erase_by: Timestamp) {
        super::erasure::raise_if_suspended_segment_late(storage.incidents(), time, db, end, erase_by).await;
    }

    pub async fn collect(
        &self, storage: &ErasureStorage, log: &DatabaseLog, head: &Versioned<Head>,
    ) -> Result<()> {
        Reclamation::over(storage, KeeperTime::new(log)).with_retirement_opt(self.retirement.as_ref()).collect_confirmed(log, head).await.map(drop)
    }

    /// [`Self::collect`] of a database of more than one shard, given what each shard has collected (SHARD-v2 R1).
    pub async fn collect_with_shard_evidence(
        &self, storage: &ErasureStorage, log: &DatabaseLog, head: &Versioned<Head>, evidence: &[ShardCollectionEvidence],
    ) -> Result<()> {
        Reclamation::over(storage, KeeperTime::new(log)).with_retirement_opt(self.retirement.as_ref())
            .collect_confirmed_with_shard_evidence(log, head, evidence).await.map(drop)
    }

    pub async fn run_erasures(&self, storage: &ErasureStorage, time: &KeeperTime, issuer: Uuid) -> Result<()> {
        Collector::over(storage, time.clone()).run_erasures(issuer).await.map(drop)
    }

    pub fn followed_successors(&self, store: Arc<UnitStore>, units: UnitStore, database: Uuid) -> Arc<dyn FollowedSuccessors> {
        Arc::new(LineageScope::new(store, units, database))
    }

    pub fn successors_through(&self, store: Arc<UnitStore>, units: UnitStore, database: Uuid, chain: &[Uuid]) -> Arc<dyn Successors> {
        Arc::new(LineageSuccessors::resolved(store, units, database, chain))
    }
}

/// The successors the domain's erase jobs recorded, which a worker's jobs and every database's heads read files through.
impl rtdb_maintenance::jobs::SuccessorSource for ByReachability {
    fn followed_successors(&self, store: Arc<UnitStore>, units: UnitStore, database: Uuid) -> Arc<dyn FollowedSuccessors> {
        ByReachability::followed_successors(self, store, units, database)
    }

    fn successors_through(&self, store: Arc<UnitStore>, units: UnitStore, database: Uuid, chain: &[Uuid]) -> Arc<dyn Successors> {
        ByReachability::successors_through(self, store, units, database, chain)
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
    pub fn over(storage: &'a ErasureStorage, time: KeeperTime) -> Self {
        Self { storage, time, retirement: None }
    }

    pub fn with_retirement(
        mut self,
        retirement: &'a rtdb_keys::KeyRetirement,
    ) -> Self {
        self.retirement = Some(retirement);
        self
    }

    pub(super) fn with_retirement_opt(
        mut self,
        retirement: Option<&'a rtdb_keys::KeyRetirement>,
    ) -> Self {
        self.retirement = retirement;
        self
    }
}

/// A root with the database whose lineage names its top page, which a walk of it has to know.
#[derive(Clone, Copy, Debug)]
struct DbRoot {
    db: Uuid,
    root: ObjectRef,
}

async fn reach_catalogs_in(
    storage: &ErasureStorage,
    roots: &[DbRoot],
    reachable: &mut BTreeSet<ObjectKey>,
    historical: bool,
) -> Result<()> {
    let cache = crate::storage::page_cache(storage.options().cache_bytes, &storage.options().memory);
    visit_catalog_objects(storage, roots, historical, &cache, |key| {
        reachable.insert(key);
        ready(Ok(true))
    }).await.map(drop)
}

/// Visits authenticated object names. A visitor that found positive reach evidence can end the walk early.
async fn visit_catalog_objects<F>(
    storage: &ErasureStorage,
    roots: &[DbRoot],
    historical: bool,
    cache: &Arc<PageCache>,
    mut visit: impl FnMut(ObjectKey) -> F + Send,
) -> Result<bool>
where F: Future<Output = Result<bool>> + Send,
{
    for DbRoot { db, root } in roots {
        let names = storage.object_names(*db).await?;
        let pages = reachable_pages(*root, storage.store().clone(), names.clone(), Arc::clone(cache));
        futures::pin_mut!(pages);
        while let Some(key) = pages.next().await {
            if !visit(key?).await? { return Ok(false); }
        }
        if !historical {
            if !BoundedCatalog::visit_staging_objects(*root, storage.store().clone(), names.clone(), cache, &mut visit).await? {
                return Ok(false);
            }
        }
        let files = BoundedCatalog::reachable_files(*root, storage.store().clone(), names, Arc::clone(cache));
        futures::pin_mut!(files);
        while let Some(descriptor) = files.next().await {
            let descriptor = descriptor?;
            for name in descriptor.object_names() {
                if !visit(ObjectKey::new(rtdb_value::object::published_object_key(name)?)?).await? { return Ok(false); }
            }
            for key in super::erasure::successor_objects(storage.store().as_ref(), storage.units(), &descriptor, historical).await? {
                if !visit(key).await? { return Ok(false); }
            }
        }
    }
    Ok(true)
}

fn db_root(db: Uuid, through: u64, digest: [u8; 32]) -> DbRoot { DbRoot { db, root: root_ref(db, rtdb_value::coord::Lsn(through), digest) } }

async fn archive_floor_bound(
    archive: &rtdb_unit_store::seal_archive::Archive<'_>, head: Option<&Versioned<Head>>,
    facts: &dyn rtdb_history::frame_facts::FrameFacts,
) -> Result<Option<Lsn>> {
    let Some(head) = head else { return Ok(None); };
    if let Some(at) = RestorableFloor::recorded_lsn(head).map_err(rtdb_log::log_error)? {
        return Ok(Some(at));
    }
    let floor = RestorableFloor::from_head(head).map_err(rtdb_log::log_error)?;
    if floor.position == 0 { return Ok(None); }
    // Older annexes carry only the version. An archived opening can authenticate the physical boundary.
    let frame = archive.signed_floor(rtdb_value::coord::Version(floor.position), head.value.recorded(), facts).await?;
    frame.map(|frame| frame.position()).transpose()
}

/// Passive state of one collection pass: the evidence it projects for the `rtdb-reclaim` kernel, which decides every
/// removal ([`rtdb_reclaim::decide_object_removal`]) and every reach ([`rtdb_reclaim::reach`]). The kernel answers
/// [`MissingEvidence`] for anything not yet projected; the pass reads exactly that from storage and asks again, so
/// missing evidence is read or aborts the pass, and never decides. Each judgment retains only memberships for its
/// candidate object. Catalog pages share the pass's bounded page cache.
struct Reachability<'a> {
    reclamation: &'a Reclamation<'a>,
    disposed: bool,
    roots: BTreeSet<CatalogRoot>,
    probes: BranchProbes<'a>,
    evidence: ReachEvidence,
    graph_entries: usize,
    root_set: RootSet,
    coverage: Coverage,
}

impl<'a> Reachability<'a> {
    async fn of(reclamation: &'a Reclamation<'a>, db: Uuid) -> Result<Self> {
        let mut reach = Self {
            reclamation, disposed: false, roots: BTreeSet::new(),
            probes: BranchProbes::new(reclamation.storage), evidence: ReachEvidence::default(), graph_entries: 0,
            root_set: RootSet::default(), coverage: Coverage::Unknown,
        };
        reach.refresh(db).await?;
        Ok(reach)
    }

    /// Reads `db`'s protections again: whether it is disposed, its current roots, its birth references and its
    /// generation coverage ([`coverage::StoredGenerations::stored`]). Every other member is read again on demand.
    async fn refresh(&mut self, db: Uuid) -> Result<()> {
        let storage = self.reclamation.storage;
        let store = storage.store().as_ref();
        self.disposed = CollectionRecords::new(store).is_disposed(db).await?;
        self.roots = current_roots(store, db, self.disposed).await?;
        self.coverage = coverage::StoredGenerations::read(store, storage.domain_name(), db).await?.stored();
        self.root_set.live = self.roots.clone();
        self.graph_entries = 0;
        self.evidence.disposed.clear();
        self.evidence.member_roots.clear();
        self.evidence.incoming_birth.clear();
        self.evidence.outgoing_births.clear();
        self.evidence.incoming_refs.clear();
        let roots = self.roots.clone();
        self.project_member(db, self.disposed, roots).await
    }

    fn clear_memberships(&mut self) {
        self.evidence.root_objects.clear();
        self.evidence.birth_index_pages.clear();
        self.evidence.birth_historical_objects.clear();
    }

    /// Projects one member: its birth references both ways, the references between databases to it (SHARD-v2 R60 P1 §6) and
    /// whether it is disposed, then its current roots, which mark it projected for the kernel.
    async fn project_member(&mut self, member: Uuid, disposed: bool, roots: BTreeSet<CatalogRoot>) -> Result<()> {
        let store = self.reclamation.storage.store().as_ref();
        let references = lineage::incoming_references(store, member).await?;
        let incoming = lineage::incoming_birth_catalog(store, member).await?;
        let outgoing = lineage::live_birth_catalogs(store, member).await?;
        // Each inspected root or birth may add one membership to each of the candidate's three probes.
        // Each database reference can add at most two members to the kernel frontier.
        let entries = 1 + 4 * (roots.len() + usize::from(incoming.is_some()) + outgoing.len())
            + 2 * references.len();
        self.graph_entries = admit_reach_entries(self.graph_entries, entries)?;
        if !references.is_empty() {
            self.evidence.incoming_refs.insert(member, references.into_iter().map(|(reference, _)| {
                ReferenceReaders { referrer: reference.referrer, listing_catalog: reference.listing_catalog }
            }).collect());
        }
        if let Some((owner, (at, digest))) = incoming {
            self.evidence.incoming_birth.insert(member, BirthReference { database: owner, root: (owner, at, digest) });
        }
        self.evidence.outgoing_births.insert(member, outgoing.into_iter()
            .map(|(child, (at, digest))| BirthReference { database: child, root: (member, at, digest) }).collect());
        if disposed {
            self.evidence.disposed.insert(member);
        }
        self.evidence.member_roots.insert(member, roots);
        Ok(())
    }

    /// Reads the one piece of evidence the kernel found missing.
    async fn supply(&mut self, missing: MissingEvidence, key: &ObjectKey) -> Result<()> {
        let storage = self.reclamation.storage;
        let store = storage.store().as_ref();
        match missing {
            MissingEvidence::MemberRoots(member) => {
                let disposed = CollectionRecords::new(store).is_disposed(member).await?;
                let roots = current_roots(store, member, disposed).await?;
                self.project_member(member, disposed, roots).await?;
            }
            MissingEvidence::RootObjects(root) => {
                let reached = self.probes.catalog_matches(root, false, |object| object == key).await?;
                self.evidence.root_objects.insert(root, reached.then(|| key.clone()).into_iter().collect());
            }
            MissingEvidence::BirthIndexPages(root) => {
                let pages = self.probes.pages(root).await?;
                futures::pin_mut!(pages);
                let mut reached = false;
                while let Some(page) = pages.next().await {
                    if page? == *key { reached = true; break; }
                }
                self.evidence.birth_index_pages.insert(root, reached.then(|| key.clone()).into_iter().collect());
            }
            MissingEvidence::BirthHistoricalObjects(root) => {
                let reached = self.probes.catalog_matches(root, true, |object| object == key).await?;
                self.evidence.birth_historical_objects.insert(root, reached.then(|| key.clone()).into_iter().collect());
            }
        }
        Ok(())
    }

    /// Walks the member's current catalogs and its durable retirement records to completion or positive evidence.
    async fn visit_governed<F>(&self, owner: Uuid, mut visit: impl FnMut(ObjectKey) -> F + Send) -> Result<bool>
    where F: Future<Output = Result<bool>> + Send,
    {
        let collection = CollectionRecords::new(self.reclamation.storage.store().as_ref());
        for &(owner, through, digest) in &self.roots {
            if !visit_catalog_objects(self.reclamation.storage, &[db_root(owner, through, digest)], false, &self.probes.cache, &mut visit).await? {
                return Ok(false);
            }
        }
        let records = collection.retirement_records(owner).await?;
        futures::pin_mut!(records);
        while let Some(record) = records.next().await {
            let (_, record) = record?;
            for object in record.retired {
                if !visit(object.key().clone()).await? { return Ok(false); }
            }
        }
        if let Some(record) = collection.final_retirement(owner).await? {
            for object in record.retired {
                if !visit(object.key().clone()).await? { return Ok(false); }
            }
        }
        Ok(true)
    }

    /// The kernel's removal decision for `key` of `db` over this pass's evidence and coverage.
    async fn decide(
        &mut self, db: Uuid, key: &ObjectKey, retirement_at: Option<u64>, claims: &Claims, ended: bool,
        readers: ReachReaders,
    ) -> Result<RemovalDecision> {
        self.clear_memberships();
        loop {
            match rtdb_reclaim::decide_object_removal(
                db, key, self.coverage, retirement_at, &self.root_set, &self.evidence, claims, ended, readers,
            ) {
                Ok(decision) => return Ok(decision),
                Err(missing) => self.supply(missing, key).await?,
            }
        }
    }

    /// The first member of `db`'s sharing lineage that reaches or protects `key`, by the kernel's reach.
    async fn reader(&mut self, db: Uuid, key: &ObjectKey, readers: ReachReaders) -> Result<Option<Uuid>> {
        self.clear_memberships();
        loop {
            match rtdb_reclaim::reach(&self.evidence, db, key, readers) {
                Ok(reader) => return Ok(reader),
                Err(missing) => self.supply(missing, key).await?,
            }
        }
    }

    /// Whether one of `db`'s own current roots, its newest among them, reaches `key` through home's image or any shard image a
    /// root of roots lists (SHARD-v2 §2, K11): each root's projected objects, which follow every listed shard root. Read
    /// again first, so a root registered since the last decision counts.
    async fn own_roots_reach(&mut self, db: Uuid, key: &ObjectKey) -> Result<bool> {
        self.refresh(db).await?;
        for &root in &self.roots {
            if self.probes.catalog_matches(root, false, |object| object == key).await? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Whether the kernel finds every object in `kept` covered by the leaf's incoming `birth` catalog.
    async fn covered_by_birth(&mut self, birth: CatalogRoot, kept: &[ObjectKey]) -> Result<bool> {
        for key in kept {
            self.clear_memberships();
            loop {
                match rtdb_reclaim::kept_covered_by_birth(&self.evidence, birth, std::slice::from_ref(key)) {
                    Ok(true) => break,
                    Ok(false) => return Ok(false),
                    Err(missing) => self.supply(missing, key).await?,
                }
            }
        }
        Ok(true)
    }
}

/// Passive visitor over the catalog snapshots of reverse references.
pub(crate) struct BranchProbes<'a> {
    storage: &'a ErasureStorage,
    cache: Arc<PageCache>,
}

impl<'a> BranchProbes<'a> {
    pub(crate) fn new(storage: &'a ErasureStorage) -> Self {
        Self { storage, cache: crate::storage::page_cache(storage.options().cache_bytes, &storage.options().memory) }
    }

    async fn pages(&self, root: CatalogRoot) -> Result<impl futures::Stream<Item = Result<ObjectKey>> + Send + 'static> {
        let storage = self.storage;
        Ok(reachable_index_pages(root_ref(root.0, rtdb_value::coord::Lsn(root.1), root.2), storage.store().clone(),
            storage.object_names(root.0).await?, Arc::clone(&self.cache)))
    }

    async fn catalog_matches(&self, (owner, through, digest): CatalogRoot, historical: bool, matches: impl Fn(&ObjectKey) -> bool + Send + Sync) -> Result<bool> {
        let mut found = false;
        visit_catalog_objects(self.storage, &[db_root(owner, through, digest)], historical, &self.cache, |key| {
            found = matches(&key);
            ready(Ok(!found))
        }).await?;
        Ok(found)
    }

    async fn reader_roots(&self, readers: impl IntoIterator<Item = Uuid, IntoIter: Send> + Send) -> Result<BTreeSet<CatalogRoot>> {
        let store = self.storage.store().as_ref();
        let collection = CollectionRecords::new(store);
        let mut roots = BTreeSet::new();
        for reader in readers {
            let observed = current_roots(store, reader, collection.is_disposed(reader).await?).await?;
            admit_reach_entries(roots.len(), observed.len())?;
            roots.extend(observed);
        }
        Ok(roots)
    }

    async fn roots_disjoint(&self, roots: &BTreeSet<CatalogRoot>, keys: &BTreeSet<ObjectKey>) -> Result<bool> {
        if keys.is_empty() { return Ok(true); }
        for &root in roots {
            if self.catalog_matches(root, false, |object| keys.contains(object)).await? {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

impl BirthEdges for BranchProbes<'_> {
    async fn incoming(&self, child: Uuid) -> Result<Option<(Uuid, CatalogRoot)>> {
        let store = self.storage.store().as_ref();
        Ok(lineage::incoming_birth_catalog(store, child).await?
            .map(|(owner, (at, digest))| (owner, (owner, at, digest))))
    }

    async fn outgoing(&self, parent: Uuid) -> Result<Vec<(Uuid, CatalogRoot)>> {
        let store = self.storage.store().as_ref();
        Ok(lineage::live_birth_catalogs(store, parent).await?.into_iter()
            .map(|(child, (at, digest))| (child, (parent, at, digest))).collect())
    }

    async fn shares(&mut self, root: CatalogRoot, wanted: &BTreeSet<ObjectKey>) -> Result<bool> {
        self.catalog_matches(root, true, |object| wanted.contains(object)).await
    }
}

fn admit_reach_entries(held: usize, additional: usize) -> Result<usize> {
    held.checked_add(additional).filter(|count| *count <= REACH_ENTRIES).ok_or_else(reach_limit)
}

/// The database's own current roots, including registered roots and open edges.
async fn current_roots(store: &UnitStore, member: Uuid, disposed: bool) -> Result<BTreeSet<CatalogRoot>> {
    let records = CollectionRecords::new(store);
    let manifest = lineage::lineage(store, member).await?;
    let register = records.read_root_register(member).await?;
    let pinned = manifest.edges.values().flat_map(|edge| edge.pinned());
    let registered = register.iter().flat_map(|register| register.walked());
    let mut roots = BTreeSet::new();
    for &(at, digest) in pinned.chain(registered) {
        roots.insert((member, at, digest));
        admit_reach_entries(0, roots.len())?;
    }
    if !disposed && !records.has_final_retirement(member).await? {
        match rtdb_fold_persisted::durable_roots::newest_cold(store, member).await? {
            Some(rtdb_fold_persisted::durable_roots::ColdRoot::Fork(fork)) => {
                roots.insert((fork.catalog_owner(), fork.at, fork.catalog_root().digest));
            }
            Some(rtdb_fold_persisted::durable_roots::ColdRoot::Root(root)) => {
                roots.insert((member, root.root_publish.through.0, root.root_publish.root));
            }
            Some(rtdb_fold_persisted::durable_roots::ColdRoot::Empty { .. }) | None => {}
        }
    }
    admit_reach_entries(0, roots.len())?;
    Ok(roots)
}

impl Reclamation<'_> {
    /// Closes a settled or aborted child's edge from the parent's lineage manifest without waking the parent.
    /// A collection pass follows because the edge may have been the last reference to the roots it pinned.
    pub async fn close_fork_edge(&self, parent: &DatabaseLog, child: Uuid) -> Result<()> {
        let database = parent.database();
        lineage::close_edge(self.storage.store().as_ref(), database, child).await?;
        if let Err(error) = self.collect_db(parent).await {
            tracing::warn!(%database, code = %error.code.name, "Could not collect after a fork edge closed");
        }
        Ok(())
    }

    /// Whether `db_id`'s root through `through` with top digest `digest` is still registered, so that collection walks from it.
    /// A reader leases a root first and checks this second: once both hold, collection can no longer take the root's files.
    pub async fn root_registered(&self, db_id: Uuid, through: u64, digest: [u8; 32]) -> Result<bool> {
        CollectionRecords::new(self.storage.store().as_ref()).registered_root(db_id, through, digest).await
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
                return self.collect_after_head(log.database(), false, None, Some(log)).await;
            }
            Err(error) => return Err(rtdb_log::log_error(error)),
        };
        let db = log.database();
        log.check_head(&observed.head.value).map_err(rtdb_log::log_error)?;
        let floor = RestorableFloor::from_head(&observed.head).map_err(rtdb_log::log_error)?;
        if rtdb_fold_persisted::durable_roots::ColdImage::of_cold_head(&observed.head.value).is_some()
            && let Some(witnessed) = self.witnessed_lower(db).await
        {
            let candidate = self.storage.parked_retention_floor(log, &observed.head, witnessed).await?;
            if candidate.position > floor.position {
                let archive = rtdb_unit_store::seal_archive::Archive::new(self.storage.store().as_ref(), self.storage.domain_name(), db);
                // The floor's signed home frame gives the physical boundary the raise is judged at (engine audit A9).
                let Some(frame) = archive.signed_floor(rtdb_value::coord::Version(candidate.position), observed.head.value.recorded(), self.storage.frame_facts()).await? else {
                    return Err(Anomaly::from_code(crate::errors::SEAL_UNAVAILABLE,
                        "The parked floor's Exact seal is unavailable"));
                };
                let at = frame.position()?;
                let raised = log.raise_restorable_floor(observed, candidate, at).await.map_err(rtdb_log::write_error)?;
                return self.collect_confirmed(log, &raised).await;
            }
        }
        self.collect_confirmed(log, &observed.head).await
    }

    async fn collect_confirmed(&self, log: &DatabaseLog, head: &Versioned<Head>) -> Result<Collected> {
        self.collect_confirmed_with_shard_evidence(log, head, &[]).await
    }

    /// SHARD supplies the cryptographically collected prefix of each required shard.
    pub async fn collect_confirmed_with_shard_evidence(
        &self, log: &DatabaseLog, head: &Versioned<Head>, evidence: &[ShardCollectionEvidence],
    ) -> Result<Collected> {
        log.check_head(&head.value).map_err(rtdb_log::log_error)?;
        // Pending segment drops are carried out first: a checked loss returns below and must not strand them. Only the
        // key deletion is re-driven here; the seated writer's own resume also asks the keepers to drop the bytes.
        CollectionRecords::new(self.storage.store().as_ref()).resume_segment_drops(log, None, |_| {}).await?;
        if let Ok(lost) = rtdb_log::lost_end::LostEnd::checked(log.database(), &head.value) {
            return match self.release_lost(lost).await {
                Ok(collected) => Ok(collected),
                Err(LossReleaseRefusal::Await(
                    rtdb_reclaim::AwaitReason::SuccessorUnrooted { .. } | rtdb_reclaim::AwaitReason::UncertifiedCoverage,
                )) => Ok(Collected { deleted: 0, pending: 1 }),
                Err(error) => Err(error.into_anomaly(log.database())),
            };
        }
        if matches!(head.value, Head::Hot { .. } | Head::Cold(_)) {
            self.ship_recovery_checkpoint(log).await?;
        }
        let lost = rtdb_log::lost_end::LostEnd::is_lost(&head.value);
        let mut collected = self.collect_after_head(log.database(), lost, Some(head), Some(log)).await?;
        if !lost && self.certify_history_collection(log, head, collected.pending, evidence).await? {
            collected.pending += 1;
        }
        if evidence.is_empty() && !matches!(head.value, Head::End { .. }) {
            let retired = self.retire_erases(log).await?;
            collected.deleted += retired.deleted;
            collected.pending += retired.pending;
        }
        Ok(collected)
    }

    /// Publishes a checked registered checkpoint after all the pages and files its catalog reaches.
    async fn ship_recovery_checkpoint(&self, log: &DatabaseLog) -> Result<()> {
        use rtdb_fold_persisted::durable_roots::{self, ColdRoot};

        let store = self.storage.store();
        if !store.has_recovery_history() { return Ok(()) }
        let db = log.database();
        let Some(registry) = CollectionRecords::new(store.as_ref()).read_root_register(db).await? else { return Ok(()) };
        let published: BTreeSet<_> = registry.root_published().collect();
        let mut candidate = None;
        for (key, image) in durable_roots::root_images(store, db).await?.into_iter().rev() {
            if let ColdRoot::Root(root) = image.decode()?
                && published.contains(&(root.root_publish.through.0, root.root_publish.root))
            {
                candidate = Some((key, image, root.root_publish.through.0, root.root_publish.root));
                break;
            }
        }
        let Some((key, image, through, digest)) = candidate else { return Ok(()) };
        let invalid = || rtdb_log::log_error(logkeeper_contract::Refusal::InvalidBasis);
        let checkpoint = image.basis.checkpoint().ok_or_else(invalid)?;
        if !checkpoint.db.same_database(&log.db) || !checkpoint.names(&image.root)
            || durable_roots::root_key(db, checkpoint.through)? != key
        {
            return Err(invalid());
        }
        checkpoint.verify_evidence(log.verifier.as_ref()).map_err(|_| invalid())?;
        let cache = crate::storage::page_cache(self.storage.options().cache_bytes, &self.storage.options().memory);
        let mut copied = BTreeSet::new();
        visit_catalog_objects(self.storage, &[db_root(db, through, digest)], false, &cache, |key| {
            let first = copied.insert(key.clone());
            async move {
                if first { store.ship_recovery_object(&key).await?; }
                Ok(true)
            }
        }).await?;
        store.ship_recovery_object(&key).await?;
        Ok(())
    }

    pub(crate) async fn collect_after_head(
        &self, db: Uuid, lost: bool, head: Option<&Versioned<Head>>, log: Option<&DatabaseLog>,
    ) -> Result<Collected> {
        let store = self.storage.store().as_ref();
        let records = CollectionRecords::new(store);
        match disposal(store, db).await? {
            Disposal::Disposing => return Ok(self.dispose_pass(db, log).await?.0),
            Disposal::Absent => return Ok(Collected::default()),
            Disposal::Undisposed => {}
        }
        if let Some(final_record) = records.final_retirement(db).await? {
            let lineage = lineage::lineage(store, db).await?;
            if !lineage.has_live_children() && lineage.edges.is_empty() {
                records.write_tombstone(db, lineage.parent(), final_record.ending).await?;
                return Ok(self.dispose_pass(db, log).await?.0);
            }
            records.delete_root_register(db).await?;
        } else if lost {
            return Ok(Collected::default());
        }
        self.collect_retired(db, head).await
    }

    async fn collect_retired(&self, db: Uuid, head: Option<&Versioned<Head>>) -> Result<Collected> {
        let store = self.storage.store().as_ref();
        let collection = CollectionRecords::new(store);
        let keep_upload_tags = self.storage.fork_staging(rtdb_store::register::Db(db))?.has_writers().await?;
        let records = collection.retirements(db).await?;
        let mut family = Reachability::of(self, db).await?;
        let mut collected = self.settle_records(&mut family, db, records, keep_upload_tags).await?;
        if let Some(final_record) = collection.final_retirement(db).await? {
            let final_collected = self.settle_final_retirement(&mut family, db, &final_record, keep_upload_tags).await?;
            collected.deleted += final_collected.deleted;
            collected.pending += final_collected.pending;
        }
        if !keep_upload_tags {
            collected.deleted += self.collect_orphans(&mut family, db, head).await?;
        }
        if let Some(head) = head {
            let cache = crate::storage::page_cache(self.storage.options().cache_bytes, &self.storage.options().memory);
            collected.deleted += root_objects::retire_root_objects(
                self.storage.store(), self.storage.object_retirement(), self.storage.domain_name(),
                self.storage.object_names(db).await?, cache, db, self.witnessed_lower(db).await, head, self.storage.frame_facts(),
            ).await?;
        }
        Ok(collected)
    }

    /// A fresh keeper lower bound judges pin expiry without waking the database. `None` where the round fails:
    /// only the database's folded witness judges its pins then, which retires late, never early.
    async fn witnessed_lower(&self, db: Uuid) -> Option<Timestamp> {
        match self.time.witness_scope().await {
            Ok(witnessed) => Some(witnessed.lower()),
            Err(error) => {
                tracing::debug!(database = %db, code = %error.code.name, "No keeper witness for collection; pins are judged by the folded one");
                None
            }
        }
    }

    /// Carries out `db`'s retirement records: for each, in root order, deletes every object it retires that no current
    /// root of the lineage reaches, then the record once none is left. Untags first what a root of `db` that was
    /// published adds, since reachability governs it from then on.
    async fn settle_records(
        &self, family: &mut Reachability<'_>, db: Uuid, records: Vec<(ObjectKey, Retirement)>,
        keep_upload_tags: bool,
    ) -> Result<Collected> {
        let store = self.storage.store().as_ref();
        let collection = CollectionRecords::new(store);
        if records.is_empty() {
            return Ok(Collected::default());
        }
        let landed = self.landed_roots(db, &records).await?;
        let claims = if keep_upload_tags { BTreeMap::new() } else { collection.claims(db).await? };
        for (_, record) in records.iter().filter(|(_, record)| landed.contains(&(record.at, record.root))) {
            for key in record.added_keys() {
                if let Some(claims) = claims.get(&key) {
                    let writer_claims: Vec<Claim> = claims.iter()
                        .filter(|claim| matches!(claim.claimant, Claimant::WriterEpoch(_)))
                        .cloned().collect();
                    collection.release_claims(&writer_claims).await?;
                }
            }
        }
        let sharded = self.is_sharded(db).await?;
        let mut collected = Collected::default();
        for (record_key, record) in records {
            if family.root_set.holds_before(db, record.at) {
                collected.pending += 1;
                continue;
            }
            let recorded = record.retired_keys();
            let added: BTreeSet<ObjectKey> = record.added_keys().into_iter().collect();
            let seals = retirement_seals::seals(store, &record_key, async {
                self.seals_of(&super::erasure::with_successors(store, self.storage.units(), recorded.clone()).await?).await
            }).await?;
            // The successors an erase named for a retired file go with it: listed first, since the stored seals are where
            // a later pass finds them once the file is gone.
            let mut retired: Vec<ObjectKey> = seals.iter().map(|(key, _)| key.clone()).filter(|key| !recorded.contains(key)).collect();
            retired.extend(recorded);
            let record_database = rtdb_unit_store::reclaim_ledger::CollectionKey::parse(&record_key, db)?.database();
            let (deleted, left) = self.settle_retired_objects(
                family, db, record_database, Some(record.at), retired, seals, &claims, &added, sharded,
            ).await?;
            collected.deleted += deleted;
            if left {
                collected.pending += 1;
            } else {
                retirement_seals::remove_seals(store, &record_key).await?;
                collection.delete_retirement(&record_key).await?;
            }
        }
        Ok(collected)
    }

    async fn settle_final_retirement(
        &self, family: &mut Reachability<'_>, db: Uuid,
        record: &FinalRetirement, keep_upload_tags: bool,
    ) -> Result<Collected> {
        let store = self.storage.store().as_ref();
        let collection = CollectionRecords::new(store);
        let claims = if keep_upload_tags { BTreeMap::new() } else { collection.claims(db).await? };
        let recorded = record.retired_keys();
        if recorded.is_empty() {
            return Ok(Collected::default());
        }
        let expanded = super::erasure::with_successors(store, self.storage.units(), recorded.clone()).await?;
        let seals = self.seals_of(&expanded).await?;
        let mut retired: Vec<ObjectKey> = seals.iter().map(|(key, _)| key.clone()).filter(|key| !recorded.contains(key)).collect();
        retired.extend(recorded);
        // The final record retires everything the ended database reached, every image of its root of roots alike, so no
        // root of its own is left to keep an object from it.
        let (deleted, left) = self.settle_retired_objects(
            family, db, record.database, None, retired, seals, &claims, &BTreeSet::new(), false,
        ).await?;
        Ok(Collected {
            deleted,
            pending: usize::from(left),
        })
    }

    /// Deletes each of `retired` no current root of the lineage reaches, and reports whether any is left.
    ///
    /// Two guards keep an object a record names as retired although a root of the database still needs it (SHARD-v2 §2, K11),
    /// whatever node wrote the record, so they also cover records written before `root_changes` judged the root of roots
    /// whole: an object the same record names as added, and, for a database of shards (`sharded`), every object one of its own
    /// current roots reaches through home's image or any shard image a root of roots lists, its newest root among them. A shard
    /// split off another lists the giver's files by reference, so one image dropping a file leaves it reached while another
    /// image still lists it. Such an object is not this record's to take, and the record settles without it: the root whose
    /// images all stop reaching it retires it in its own record. It is neither deleted nor punctured.
    #[allow(clippy::too_many_arguments)]
    async fn settle_retired_objects(
        &self, family: &mut Reachability<'_>, db: Uuid,
        record_database: Uuid, at: Option<u64>, retired: Vec<ObjectKey>, seals: Vec<(ObjectKey, UnitSeal)>,
        claims: &BTreeMap<ObjectKey, Vec<Claim>>, added: &BTreeSet<ObjectKey>, sharded: bool,
    ) -> Result<(usize, bool)> {
        if record_database != db {
            return Err(Anomaly::from_code(
                crate::errors::COLLECTION_DATABASE,
                format!("Retirement record belongs to database {record_database}, not {db}"),
            ));
        }
        for key in &retired {
            if rtdb_unit_store::reclaim_ledger::exclusive_database(key).is_some_and(|owner| owner != db) {
                return Err(Anomaly::from_code(
                    crate::errors::COLLECTION_DATABASE,
                    format!("Retired object {} belongs to another database, not {db}", key.as_str()),
                ));
            }
        }
        let store = self.storage.store().as_ref();
        let collection = CollectionRecords::new(store);
        let mut left = false;
        let mut deleted = BTreeSet::new();
        // What a root of the database still needs is not the record's to take (SHARD-v2 §2, K11).
        let mut kept = BTreeSet::new();
        let mut candidates = Vec::with_capacity(retired.len());
        for key in retired {
            if added.contains(&key) {
                kept.insert(key);
            } else if sharded && family.own_roots_reach(db, &key).await? {
                tracing::warn!(metric = "rtdb_collection_shared_retirement_kept", %db, object = %key,
                    "A retired object is still reached by an image of a root of roots; it is kept");
                kept.insert(key);
            } else {
                candidates.push(key);
            }
        }
        let retired = candidates;
        // A retirement record's objects are governed by reachability alone: their upload claims leave with them.
        let no_claims = Claims::default();
        for key in retired {
            family.refresh(db).await?;
            match family.decide(db, &key, at, &no_claims, false, ReachReaders::OtherThan(db)).await? {
                RemovalDecision::Delete => {}
                RemovalDecision::Keep(KeepReason::UnsettledRetirement | KeepReason::UnknownCoverage) => {
                    left = true;
                    break;
                }
                RemovalDecision::Keep(_) => {
                    left = true;
                    continue;
                }
            }
            self.storage.object_retirement().retire(store, &key).await?;
            if let Some(claims) = claims.get(&key) { collection.release_claims(claims).await?; }
            deleted.insert(key);
        }
        // Settling punctures every object the record retires, not only this pass's deletions: an earlier pass may
        // have deleted some and failed before puncturing them.
        let punctured: Vec<(ObjectKey, Option<UnitSeal>)> = seals.into_iter()
            .filter(|(key, _)| !kept.contains(key) && (!left || deleted.contains(key)))
            .map(|(key, seal)| (key, Some(seal))).collect();
        let punctured = self.unshared(family, db, punctured).await?;
        self.puncture_retired(db, &punctured, BTreeSet::new()).await?;
        Ok((deleted.len(), left))
    }

    /// Whether `db` is a database of shards: its newest root is a root of roots that lists a shard root, or its placement
    /// names a shard other than home, as it keeps doing once the shard merged back (SHARD-v2 §2). A database of one shard
    /// is not, and its records are settled as they always were. An ended database is judged by its final record alone.
    async fn is_sharded(&self, db: Uuid) -> Result<bool> {
        let store = self.storage.store().as_ref();
        if CollectionRecords::new(store).has_final_retirement(db).await? {
            return Ok(false);
        }
        let Some(root) = rtdb_fold_persisted::durable_roots::newest_root(store, db).await? else { return Ok(false) };
        let catalog = self.collection_catalog(db, &root).await?;
        let placed = catalog.head_image()?.is_some_and(|meta| {
            meta.shard_placement().shards().any(|shard| shard != rtdb_format::log_record::shard::ShardId::HOME)
        });
        Ok(!catalog.shard_roots().is_empty() || placed)
    }

    /// The roots of `db`'s retirement `records` whose `RootPublish` landed: those its root register records as
    /// published, and each one a cut's record retires the top page of.
    async fn landed_roots(&self, db: Uuid, records: &[(ObjectKey, Retirement)]) -> Result<BTreeSet<(u64, [u8; 32])>> {
        let mut landed: BTreeSet<(u64, [u8; 32])> = CollectionRecords::new(self.storage.store().as_ref())
            .read_root_register(db).await?.iter().flat_map(RootRegister::root_published).collect();
        let superseded: BTreeSet<&str> = records.iter()
            .flat_map(|(_, record)| record.retired.iter().map(|object| object.key().as_str())).collect();
        let names = self.storage.object_names(db).await?;
        for (_, record) in records {
            let top = rtdb_fold_persisted::catalog::root_key(&root_ref(db, rtdb_value::coord::Lsn(record.at), record.root), &names)?;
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
                    if family.reader(db, &named, ReachReaders::Any).await?.is_some() {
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
            let Some(named) = keys.recorded_objects(ring).await? else {
                let collection = if objects.is_empty() { KeyringCollection::UploadClaim } else { KeyringCollection::RecordedRetirement };
                require_regional_collection(ring, collection, keys.settle(ring).await?)?;
                continue;
            };
            for (key, seal) in objects {
                match self.storage.units().puncture_object(key, seal).await {
                    Ok(()) | Err(StorageError::KeyPunctured { .. }) => {}
                    Err(error) => return Err(error.into()),
                }
            }
            let emptied = if named.is_empty() {
                if remaining_tags.is_none() {
                    remaining_tags = Some(CollectionRecords::new(self.storage.store().as_ref()).claims(db).await?);
                }
                !remaining_tags.iter().flat_map(|claims| claims.values()).flatten().any(|claim| claim.ring == Some(ring))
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
            } else {
                // A retried puncture can be a no-op on the primary after its earlier secondary follow failed.
                require_regional_collection(ring, KeyringCollection::PuncturedObjects, keys.settle(ring).await?)?;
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
        &self, family: &mut Reachability<'_>, db: Uuid, head: Option<&Versioned<Head>>,
    ) -> Result<usize> {
        let store = self.storage.store().as_ref();
        let collection = CollectionRecords::new(store);
        let tags = collection.claims(db).await?;
        let ended = family.disposed || collection.has_final_retirement(db).await?;
        let registered = collection.registered_epoch(db).await?;
        let has_live_roots = collection.has_registered_root(db).await?;
        let archive = rtdb_unit_store::seal_archive::Archive::new(store, self.storage.domain_name(), db);
        let archive_floor = archive_floor_bound(&archive, head, self.storage.frame_facts()).await?.unwrap_or(Lsn(0));
        let mut expired: BTreeSet<_> = archive.retired(archive_floor).await?.into_iter().collect();
        expired.extend(tags.keys().filter(|key| archive.expired_upload(key, archive_floor)).cloned());
        let mut active_erases = BTreeSet::new();
        let erase_issuers: BTreeSet<Uuid> = tags.values().flatten()
            .filter_map(|claim| match claim.claimant {
                Claimant::EraseJob { issuer, .. } => Some(issuer),
                _ => None,
            })
            .collect();
        for issuer in erase_issuers {
            for position in rtdb_fold_persisted::ledger::erase_ledger::listed(store, self.storage.domain_name(), issuer).await? {
                active_erases.insert((issuer, position));
            }
        }
        family.root_set.registered_epoch = registered;
        family.root_set.has_live_roots = has_live_roots;
        let mut claims = Claims {
            by_object: tags.iter().map(|(key, claims)| (key.clone(), claims.iter().map(claim_evidence).collect())).collect(),
            active_erases,
            unrooted_tail: BTreeSet::new(),
        };
        let collectable = |claim: &Claim| rtdb_reclaim::claim_collectable(&claim_evidence(claim), &family.root_set, &claims, ended);
        let mut ended_claims: BTreeMap<_, &[Claim]> = tags.iter()
            .filter(|(_, claims)| claims.iter().all(collectable))
            .map(|(key, claims)| (key, claims.as_slice())).collect();
        for key in &expired {
            ended_claims.insert(key, tags.get(key).map_or(&[], Vec::as_slice));
        }
        if ended_claims.is_empty() {
            return Ok(0);
        }
        claims.unrooted_tail = self.unrooted(db).await?;
        let candidates: Vec<(&ObjectKey, &[Claim])> = ended_claims.into_iter()
            .filter(|(key, _)| expired.contains(*key) || family.disposed || !rtdb_unit_store::receipt_seals::owns(self.storage.domain_name(), db, key))
            .collect();
        let keys: Vec<ObjectKey> = candidates.iter().map(|(key, _)| (*key).clone()).collect();
        let seals: BTreeMap<ObjectKey, UnitSeal> = self.seals_of(&keys).await?.into_iter().collect();
        let (mut deleted, mut rings) = (Vec::new(), BTreeSet::new());
        // An archive upload past its floor has expired: no claim or log tail keeps it, only reach does.
        let expired_claims = Claims::default();
        for (key, claims_of_key) in candidates {
            family.refresh(db).await?;
            let evidence = if expired.contains(key) { &expired_claims } else { &claims };
            match family.decide(db, key, None, evidence, ended, ReachReaders::Any).await? {
                RemovalDecision::Keep(KeepReason::ReachableBy(_)) => {
                    collection.release_claims(claims_of_key).await?;
                    continue;
                }
                RemovalDecision::Keep(_) => continue,
                RemovalDecision::Delete => {}
            }
            if self.is_current_root_object(family, db, key).await? {
                collection.release_claims(claims_of_key).await?;
                continue;
            }
            let punctured = self.puncture_then_delete(family, db, key, seals.get(key).copied()).await?;
            collection.release_claims(claims_of_key).await?;
            rings.extend(claims_of_key.iter().filter_map(|claim| claim.ring));
            deleted.push((key.clone(), punctured));
        }
        let count = deleted.len();
        self.puncture_retired(db, &deleted, rings).await?;
        let retired = deleted.iter().map(|(key, _)| key).filter(|key| expired.contains(*key)).collect();
        archive.forget_deleted(&retired).await?;
        Ok(count)
    }

    /// Deletes `key`, which no current root of the lineage reaches, after puncturing it under `seal` (IDEAL §5, GC
    /// step 4). The stored header remains available for a retry until the recovery region settles the puncture.
    /// Answers the seal it punctured, `None`
    /// where the keyring entry is shared with an object a current root reaches ([`Self::unshared`]).
    async fn puncture_then_delete(
        &self, family: &mut Reachability<'_>, db: Uuid, key: &ObjectKey, seal: Option<UnitSeal>,
    ) -> Result<Option<UnitSeal>> {
        let punctured = match seal {
            Some(seal) => self.unshared(family, db, vec![(key.clone(), Some(seal))]).await?.into_iter().next().and(Some(seal)),
            None => None,
        };
        if let Some(seal) = punctured {
            let collection = match self.storage.units().puncture_object(key, seal).await {
                Ok(()) => KeyringCollection::PuncturedObjects,
                Err(StorageError::KeyPunctured { .. } | StorageError::UnitKeyMissing { .. }) => KeyringCollection::RecordedRetirement,
                Err(error) => return Err(error.into()),
            };
            let ring = seal.ring();
            let regions = self.storage.units().keys().settle(ring).await?;
            require_regional_collection(ring, collection, regions)?;
        }
        self.storage.object_retirement().retire(self.storage.store().as_ref(), key).await?;
        Ok(punctured)
    }

    /// Whether `key` is the object of a root of `db` that is current: one root retirement, not its tag, governs.
    async fn is_current_root_object(&self, family: &Reachability<'_>, db: Uuid, key: &ObjectKey) -> Result<bool> {
        if !key.as_str().starts_with(&format!("db/{db}/roots/")) {
            return Ok(false);
        }
        let bytes = match self.storage.store().read_object(key, ObjectRead::Fresh).await {
            Ok(bytes) => bytes,
            Err(rtdb_blob::error::Error::MissingObject(_)) => return Ok(false),
            Err(error) => return Err(error.into()),
        };
        Ok(match rtdb_fold_persisted::durable_roots::RootObject::decode(&bytes)?.image()?.decode()? {
            rtdb_fold_persisted::durable_roots::ColdRoot::Root(root) => family.roots.contains(&(db, root.root_publish.through.0, root.root_publish.root)),
            rtdb_fold_persisted::durable_roots::ColdRoot::Fork(_) | rtdb_fold_persisted::durable_roots::ColdRoot::Empty { .. } => true,
        })
    }

    /// The objects `db`'s log names beyond its newest root, settling the `LogTail` claims a root reaches.
    async fn unrooted(&self, db: Uuid) -> Result<BTreeSet<ObjectKey>> {
        let store = self.storage.store().as_ref();
        let collection = CollectionRecords::new(store);
        let registered = collection.read_root_register(db).await?
            .and_then(|register| register.live.iter().map(|(through, _)| *through).max());
        let cut = rtdb_fold_persisted::durable_roots::newest_root(store, db).await?.map(|root| root.root_publish.through.0);
        let newest = registered.max(cut);
        let entries = collection.log_tail_claims(db).await?;
        if let Some(through) = newest
            && entries.iter().any(|claim| matches!(claim.claimant, Claimant::LogTail(at) if at <= through))
        {
            collection.settle_log_tail(db, through).await?;
        }
        let mut kept = BTreeSet::new();
        for claim in entries {
            if matches!(claim.claimant, Claimant::LogTail(at) if newest.is_none_or(|through| at > through)) {
                kept.insert(claim.object);
            }
        }
        Ok(kept)
    }

    /// Collects the disposed `db_id`, for the node its `dispose` item fires on: carries out its retirement records, the
    /// last of which retires everything its roots reached, deletes what it uploaded that nothing reaches, and once no
    /// fork child needs one of its pins sweeps its own prefixes, keeping what a member of its lineage still reaches.
    /// Its lineage manifest stays while it has fork children, which the last of them removes.
    pub async fn collect_disposed(&self, log: &DatabaseLog) -> Result<DisposalProgress> {
        let db_id = log.database();
        match disposal(self.storage.store().as_ref(), db_id).await? {
            Disposal::Disposing => Ok(self.dispose_pass(db_id, Some(log)).await?.1),
            Disposal::Absent => self.disposal_progress(db_id).await,
            Disposal::Undisposed => Err(Anomaly::from_code(crate::errors::NOT_DISPOSED, "The database id is not disposed")),
        }
    }

    pub(super) async fn disposal_progress(&self, db_id: Uuid) -> Result<DisposalProgress> {
        let collection = CollectionRecords::new(self.storage.store().as_ref());
        let Some(settled) = collection.finish_disposal(db_id).await? else {
            return Ok(DisposalProgress::Remaining { until: self.next_disposal_pass() });
        };
        let now = self.time.witness_scope().await?;
        if settled.lease_deadline.judge(now) == rtdb_log::Verdict::Past {
            Ok(DisposalProgress::Gone(settled))
        } else {
            Ok(DisposalProgress::Remaining {
                until: settled.lease_deadline.as_timestamp().max(self.next_disposal_pass()),
            })
        }
    }

    async fn dispose_pass(&self, db_id: Uuid, log: Option<&DatabaseLog>) -> Result<(Collected, DisposalProgress)> {
        self.collect_disposal(db_id, log).await
    }

    async fn collect_disposal(&self, db_id: Uuid, log: Option<&DatabaseLog>) -> Result<(Collected, DisposalProgress)> {
        let store = self.storage.store().as_ref();
        let collection = CollectionRecords::new(store);
        // The deadline worker must observe or fence every admitted upload before we delete objects or their tags.
        if self.storage.fork_staging(rtdb_store::register::Db(db_id))?.has_writers().await? {
            return Ok((Collected::default(), DisposalProgress::Remaining { until: self.next_disposal_pass() }));
        }
        collection.delete_root_register(db_id).await?;
        // A reference between databases that reaches nothing this database governs no longer holds it (SHARD-v2 R60 P1 §6).
        let mut family = Reachability::of(self, db_id).await?;
        self.retire_references(&mut family, db_id).await?;
        let mut collected = self.settle_records(&mut family, db_id, collection.retirements(db_id).await?, false).await?;
        if let Some(final_record) = collection.final_retirement(db_id).await? {
            let final_collected = self.settle_final_retirement(&mut family, db_id, &final_record, false).await?;
            collected.deleted += final_collected.deleted;
            collected.pending += final_collected.pending;
        }
        collected.deleted += self.collect_orphans(&mut family, db_id, None).await?;
        if collected.pending > 0
            && !self.certified_leaf_birth_release(&mut family, db_id, &mut collected).await?
        {
            // The final retirement waits on the objects a live database still reaches, condemned ones among them.
            let kept: Vec<ObjectKey> = collection.final_retirement(db_id).await?
                .map_or_else(Vec::new, |record| record.retired_keys());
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
        let swept = self.sweep_disposed(&mut family, db_id).await?;
        collected.deleted += swept.deleted;
        if !swept.incidents.is_empty() {
            return Err(super::erasure::ErasureIncident::failure(&swept.incidents));
        }
        if !swept.gone {
            let until = swept.condemned.map_or_else(|| self.next_disposal_pass(), |condemned| condemned.min(self.next_disposal_pass()));
            return Ok((collected, DisposalProgress::Remaining { until }));
        }
        let parent = collection.tombstones(db_id).await?.first().and_then(Tombstone::parent);
        let (deleted, progress) = self.forget_ended(db_id, log).await?;
        collected.deleted += deleted;
        let mut ancestor = parent;
        while let Some(live) = ancestor {
            if disposal(store, live).await? == Disposal::Undisposed && !collection.has_final_retirement(live).await? {
                collected.deleted += self.collect_retired(live, None).await?.deleted;
            }
            ancestor = rtdb_unit_store::crypt::lineage::lineage(store, live).await?.parent();
        }
        Ok((collected, progress))
    }

    /// Retires a tagged reference only when all of its readers' current roots are disjoint from the member's governed objects.
    async fn retire_references(&self, family: &mut Reachability<'_>, owner: Uuid) -> Result<()> {
        const PROBE_KEYS: usize = 1024;
        let store = self.storage.store().as_ref();
        let references = lineage::incoming_references(store, owner).await?;
        if references.is_empty() {
            return Ok(());
        }
        let probes = &family.probes;
        for (reference, tag) in references {
            let captured = probes.reader_roots(reference.readers()).await?;
            let reader_roots = &captured;
            let mut keys = BTreeSet::new();
            let disjoint = family.visit_governed(owner, |object| {
                keys.insert(object);
                let batch = (keys.len() == PROBE_KEYS).then(|| std::mem::take(&mut keys));
                async move {
                    match batch {
                        Some(batch) => probes.roots_disjoint(reader_roots, &batch).await,
                        None => Ok(true),
                    }
                }
            }).await?;
            if disjoint && probes.roots_disjoint(reader_roots, &keys).await?
                && probes.reader_roots(reference.readers()).await? == captured
            {
                lineage::retire_reference(store, owner, reference.referrer, &tag).await?;
            }
        }
        family.refresh(owner).await
    }

    async fn certified_leaf_birth_release(
        &self, family: &mut Reachability<'_>, db_id: Uuid, collected: &mut Collected,
    ) -> Result<bool> {
        let store = self.storage.store().as_ref();
        let collection = CollectionRecords::new(store);
        let incoming = lineage::incoming_birth_catalog(store, db_id).await?;
        let check = rtdb_reclaim::BirthReleaseCheck {
            is_disposed: collection.is_disposed(db_id).await?,
            has_lineage_holds: self.has_lineage_holds(db_id).await?,
            has_pending_registry: self.disposal_pending(db_id).await?.is_some(),
            has_incoming_birth: incoming.is_some(),
        };
        if !check.ready() {
            return Ok(false);
        }
        let Some((owner, (at, digest))) = incoming else { return Ok(false) };
        let retry = self.settle_records(family, db_id, collection.retirements(db_id).await?, false).await?;
        collected.deleted += retry.deleted;
        collected.pending = retry.pending;
        if let Some(final_record) = collection.final_retirement(db_id).await? {
            let final_retry = self.settle_final_retirement(family, db_id, &final_record, false).await?;
            collected.deleted += final_retry.deleted;
            collected.pending += final_retry.pending;
        }
        if collected.pending == 0 {
            return Ok(true);
        }
        let mut kept = Vec::new();
        let mut recorded_keys: Vec<ObjectKey> = collection.retirements(db_id).await?
            .into_iter().flat_map(|(_, record)| record.retired_keys()).collect();
        if let Some(final_record) = collection.final_retirement(db_id).await? {
            recorded_keys.extend(final_record.retired_keys());
        }
        let expanded = super::erasure::with_successors(store, self.storage.units(), recorded_keys).await?;
        for key in expanded {
            match store.head_fresh(&key).await {
                Ok(_) | Err(rtdb_blob::error::Error::InvalidRange { .. } | rtdb_blob::error::Error::CorruptUnit { .. }) => kept.push(key),
                Err(rtdb_blob::error::Error::MissingObject(_)) => {}
                Err(error) => return Err(error.into()),
            }
        }
        family.covered_by_birth((owner, at, digest), &kept).await
    }

    /// Writes `db_id`'s create-only [`FinalRetirement`] before its tombstone: everything its own current roots reach
    /// and every object its log tail claims beyond them.
    pub(crate) async fn record_disposal(&self, db_id: Uuid, ending: DisposalEnd) -> Result<()> {
        let records = CollectionRecords::new(self.storage.store().as_ref());
        if !records.has_final_retirement(db_id).await? {
            self.write_disposal_record(db_id, ending).await?;
        }
        Ok(())
    }

    async fn write_disposal_record(&self, db_id: Uuid, ending: DisposalEnd) -> Result<()> {
        let retired = self.ended_reach(db_id).await?;
        let record = FinalRetirement::from_keys(db_id, ending, retired)?;
        CollectionRecords::new(self.storage.store().as_ref()).write_final_retirement(&record).await
    }

    /// Everything the ended `db_id`'s own current roots reach, and every object its log tail claims beyond them.
    async fn ended_reach(&self, db_id: Uuid) -> Result<BTreeSet<ObjectKey>> {
        let store = self.storage.store().as_ref();
        let collection = CollectionRecords::new(store);
        let mut roots: BTreeSet<(u64, [u8; 32])> = BTreeSet::new();
        if let Some(register) = collection.read_root_register(db_id).await? {
            roots.extend(register.live.iter().copied());
        }
        if let Some(root) = rtdb_fold_persisted::durable_roots::newest_root(store, db_id).await? {
            roots.insert((root.root_publish.through.0, root.root_publish.root));
        }
        let mut retired = BTreeSet::new();
        let refs: Vec<DbRoot> = roots.iter().map(|(through, digest)| db_root(db_id, *through, *digest)).collect();
        self.reach(&refs, &mut retired).await?;
        for claim in collection.log_tail_claims(db_id).await? {
            retired.insert(claim.object);
        }
        Ok(retired)
    }

    pub async fn release_lost(&self, lost: rtdb_log::lost_end::LostEnd) -> std::result::Result<Collected, LossReleaseRefusal> {
        let store = self.storage.store().as_ref();
        let collection = CollectionRecords::new(store);
        let db_id = lost.db();
        match disposal(store, db_id).await? {
            Disposal::Absent if !lineage::exists(store, db_id).await? => return Ok(Collected::default()),
            Disposal::Disposing => return Ok(self.dispose_pass(db_id, None).await?.0),
            Disposal::Absent | Disposal::Undisposed => {}
        }
        if !collection.has_final_retirement(db_id).await? {
            let rooted = SuccessorRooted::read(store, self.storage.domain_name(), lost).await?;
            self.release(rooted).await?;
        } else {
            collection.delete_root_register(db_id).await?;
        }
        Ok(self.collect_after_head(db_id, true, None, None).await?)
    }

    pub async fn release_lost_to_dropped(
        &self, lost: rtdb_log::lost_end::LostEnd, dropped: rtdb_log::ended::LogEnded,
    ) -> Result<()> {
        let store = self.storage.store().as_ref();
        let collection = CollectionRecords::new(store);
        let db_id = lost.db();
        if lost.successor() != dropped.db() || collection.has_final_retirement(db_id).await? {
            return Ok(());
        }
        match disposal(store, db_id).await? {
            Disposal::Absent if !lineage::exists(store, db_id).await? => Ok(()),
            Disposal::Disposing => Ok(()),
            Disposal::Absent | Disposal::Undisposed => self.record_loss_release(db_id).await,
        }
    }

    async fn release(&self, rooted: SuccessorRooted) -> Result<()> {
        self.record_loss_release(rooted.lost()).await
    }

    async fn record_loss_release(&self, db_id: Uuid) -> Result<()> {
        let store = self.storage.store().as_ref();
        let collection = CollectionRecords::new(store);
        if !collection.has_final_retirement(db_id).await? {
            let mut retired = self.ended_reach(db_id).await?;
            retired.extend(rtdb_fold_persisted::durable_roots::root_objects(store, db_id).await?.into_iter().map(|(key, _)| key));
            let record = FinalRetirement::from_keys(db_id, DisposalEnd::DeclaredLoss, retired)?;
            collection.write_final_retirement(&record).await?;
        }
        collection.delete_root_register(db_id).await
    }

    /// The database `db` succeeds as its declared-loss successor, as `db`'s lineage manifest records its birth.
    pub async fn lost_predecessor(&self, db: Uuid) -> Result<Option<Uuid>> {
        Ok(rtdb_unit_store::crypt::lineage::lineage(self.storage.store().as_ref(), db).await?.born_of
            .filter(|parent| parent.birth == rtdb_unit_store::crypt::lineage::Birth::DeclaredLoss).map(|parent| parent.database))
    }

    fn next_disposal_pass(&self) -> Timestamp {
        Timestamp(self.storage.options().wall.now().as_micros().saturating_add(micros(self.storage.options().disposal_pace)))
    }

    /// Deletes the disposed `db_id`'s root register if still present.
    async fn disposal_pending(&self, db_id: Uuid) -> Result<Option<Timestamp>> {
        let collection = CollectionRecords::new(self.storage.store().as_ref());
        if collection.read_root_register(db_id).await?.is_some() {
            collection.delete_root_register(db_id).await?;
        }
        Ok(None)
    }

    async fn has_lineage_holds(&self, database: Uuid) -> Result<bool> {
        let store = self.storage.store().as_ref();
        let manifest = lineage::lineage(store, database).await?;
        Ok(manifest.has_live_children() || !manifest.edges.is_empty())
    }

    async fn sweep_disposed(&self, family: &mut Reachability<'_>, db_id: Uuid) -> Result<Swept> {
        let store = self.storage.store().as_ref();
        let collection = CollectionRecords::new(store);
        let database_id: String = rtdb_fold_persisted::catalog::database_id(db_id).0.iter().map(|byte| format!("{byte:02x}")).collect();
        let mut prefixes = vec![
            format!("{PAGES}/{database_id}"), format!("~rtdb-v1/{}", db_id.simple()), format!("db/{db_id}"),
            rtdb_unit_store::receipt_seals::prefix(self.storage.domain_name(), db_id),
            rtdb_unit_store::held_answers::HeldAnswers::prefix(db_id),
        ];
        prefixes.extend(CollectionRecords::sweep_prefixes(db_id));
        // A descendant reads `db_id`'s erase ledger by reference and follows the successors that name its patches; every
        // descendant hangs under a fork child that the lineage manifest still lists.
        let ledger_kept = self.has_lineage_holds(db_id).await?;
        if !ledger_kept {
            prefixes.extend(crate::progress::EraseProgressRecords::disposal_prefixes(self.storage.domain_name(), db_id));
            prefixes.push(super::erasure::patch_prefix(self.storage.domain_name(), db_id));
        }
        let mut listed = Vec::new();
        for prefix in prefixes {
            listed.extend(store.list(Some(&ObjectKey::new(prefix)?)).await?.into_iter().map(|object| object.key));
        }
        let seals: BTreeMap<ObjectKey, UnitSeal> = self.seals_of(&listed).await?.into_iter().collect();
        let (mut deleted, mut kept) = (Vec::new(), ledger_kept);
        let mut reached = Vec::new();
        let no_claims = Claims::default();
        for key in listed {
            family.refresh(db_id).await?;
            match family.decide(db_id, &key, None, &no_claims, true, ReachReaders::Any).await? {
                RemovalDecision::Delete => {}
                RemovalDecision::Keep(KeepReason::ReachableBy(_)) => {
                    kept = true;
                    reached.push(key);
                    continue;
                }
                RemovalDecision::Keep(_) => {
                    kept = true;
                    continue;
                }
            }
            if !collection.is_disposed(db_id).await? {
                return Err(Anomaly::from_code(crate::errors::DISPOSED_MARK_LOST, "A disposed database id is no longer marked disposed"));
            }
            let punctured = self.puncture_then_delete(family, db_id, &key, seals.get(&key).copied()).await?;
            deleted.push((key, punctured));
        }
        let count = deleted.len();
        self.puncture_retired(db_id, &deleted, BTreeSet::new()).await?;
        let gone = !kept && collection.read_root_register(db_id).await?.is_none();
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
            if family.reader(db_id, &key, ReachReaders::Any).await?.is_none() { continue; }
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
                && let Some(reader) = family.reader(db_id, &key, ReachReaders::Live).await?
            {
                let incident = super::erasure::ErasureIncident::ReachedPastDeadline { object: key.clone(), erase_by, reader };
                incident.raise(self.storage.incidents());
                incidents.push(incident);
            }
            condemned = Some(condemned.map_or(erase_by, |until| until.min(erase_by)));
        }
        Ok((condemned, incidents))
    }

    /// Unlinks a swept leaf. The tombstone retains its parent for a retry of the predecessor's collection.
    pub(crate) async fn forget_ended(&self, db_id: Uuid, log: Option<&DatabaseLog>) -> Result<(usize, DisposalProgress)> {
        let store = self.storage.store().as_ref();
        let collection = CollectionRecords::new(store);
        let tombstones = collection.tombstones(db_id).await?;
        let Some(tombstone) = tombstones.first() else { return Ok((0, self.disposal_progress(db_id).await?)) };
        let lineage = lineage::lineage(store, db_id).await?;
        if lineage.has_live_children() || !lineage.edges.is_empty() {
            return Ok((0, DisposalProgress::Remaining { until: self.next_disposal_pass() }));
        }
        // What the sweep left must still be certified before the lineage forgets the leaf and its key series goes.
        let coverage = coverage::StoredGenerations::read(store, self.storage.domain_name(), db_id).await?.stored();
        if coverage != Coverage::Known {
            tracing::warn!(database = %db_id, "A swept database's stored generations are not certified, so its key series stays");
            return Ok((0, DisposalProgress::Remaining { until: self.next_disposal_pass() }));
        }
        let reference = lineage::incoming_birth_catalog(store, db_id).await?;
        let parent = tombstone.parent();
        if parent.is_none() && lineage_secrets::is_founder(store, db_id).await? {
            self.storage.families().destroy(db_id).await?;
        }
        if let Some(parent) = parent {
            lineage::hold_disposing_child(store, parent, db_id).await?;
            lineage::forget_child(store, parent, db_id).await?;
        }
        lineage_secrets::forget_birth(store, db_id).await?;
        if let Some((owner, _)) = reference {
            lineage::release_birth_root(store, owner, db_id).await?;
        }
        let gone_evidence = rtdb_reclaim::DisposalEvidence {
            ending: rtdb_reclaim::CheckedEnding::dropped(db_id, 0, None),
            witness: None,
            lineage_destroyed: false,
            successor_rooted_or_ended: true,
            coverage,
            has_root_objects: false,
            has_root_register: false,
            has_final_retirement: true,
            tombstone: rtdb_reclaim::TombstoneEvidence { present: true, parent },
            has_fork_staging_writers: false,
            lineage: rtdb_reclaim::LineageEvidence::default(),
            remaining_objects: false,
            condemned_until: None,
            progress_swept: true,
            ledger_swept: true,
        };
        if let (Some(retirement), rtdb_reclaim::DisposalVerdict::Gone(condemned)) =
            (self.retirement, rtdb_reclaim::disposal_verdict(&gone_evidence))
        {
            let db_keys = rtdb_keys::database_keys::DatabaseKeys::new(
                Arc::clone(self.storage.keys()),
                db_id,
                rtdb_fold_persisted::catalog::database_id(db_id),
            );
            db_keys.destroy_series(retirement, &condemned).await?;
        }
        let mut deleted = 0;
        if let Some(parent) = parent && (collection.has_final_retirement(parent).await? || collection.is_disposed(parent).await?) {
            let parent_log = log.map(|log| log.sibling(parent));
            deleted += Box::pin(self.collect_after_head(parent, true, None, parent_log.as_ref())).await?.deleted;
            if !lineage::lineage(store, parent).await?.has_live_children()
                && (collection.has_final_retirement(parent).await? || collection.is_disposed(parent).await?)
            {
                return Ok((deleted, DisposalProgress::Remaining { until: self.next_disposal_pass() }));
            }
        }
        if tombstone.ending() != DisposalEnd::DeclaredLoss {
            let empty_log = match (tombstone.ending(), log) {
                (DisposalEnd::Unborn, _) => true,
                (DisposalEnd::Dropped { end }, Some(log)) => disposed_log::retire(&collection, log, logkeeper_contract::Lsn(end)).await?,
                (DisposalEnd::Dropped { .. } | DisposalEnd::DeclaredLoss, _) => false,
            };
            if !collection.prepare_disposal_completion(tombstone, empty_log).await? {
                return Ok((deleted, DisposalProgress::Remaining { until: self.next_disposal_pass() }));
            }
        }
        lineage::remove(store, db_id).await?;
        if let Some(parent) = parent {
            collection.forget_left_child(parent, db_id).await?;
        } else {
            collection.forget_tombstones(tombstones).await?;
        }
        let progress = self.disposal_progress(db_id).await?;
        if let Some(parent) = parent && collection.disposal_settled(db_id).await?.is_some() {
            lineage::release_disposing_child(store, parent, db_id).await?;
        }
        Ok((deleted, progress))
    }

    /// The pages and published files each root reaches.
    async fn reach(&self, roots: &[DbRoot], reachable: &mut BTreeSet<ObjectKey>) -> Result<()> {
        self.reach_catalogs(roots, reachable, false).await
    }

    async fn reach_catalogs(&self, roots: &[DbRoot], reachable: &mut BTreeSet<ObjectKey>, historical: bool) -> Result<()> {
        reach_catalogs_in(self.storage, roots, reachable, historical).await
    }

    /// Counts retirement records and claims for one database and audits its own storage prefixes.
    async fn audit(&self, db: Uuid) -> Result<Audit> {
        let store = self.storage.store().as_ref();
        let collection = CollectionRecords::new(store);
        let mut audit = Audit { members: BTreeSet::from([db]), ..Audit::default() };
        let retirements = collection.retirements(db).await?.len();
        if retirements > 0 { audit.retirements.insert(db, retirements); }
        let claims = collection.claims(db).await?;
        if !claims.is_empty() { audit.tagged.insert(db, claims.len()); }
        audit.disposed = usize::from(collection.is_disposed(db).await?);
        let allocations = claims.keys().filter_map(allocation_prefix).collect();
        (audit.strays, audit.unreadable) = self.strays(db, allocations).await?;
        Ok(audit)
    }

    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    pub async fn audit_for_test(&self, db: Uuid) -> Result<Audit> {
        self.audit(db).await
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
        let database_id: String = rtdb_fold_persisted::catalog::database_id(db).0.iter().map(|byte| format!("{byte:02x}")).collect();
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
                Ok(_) | Err(rtdb_blob::error::Error::InvalidRange { .. } | rtdb_blob::error::Error::CorruptUnit { .. }) => strays.push(key),
                Err(rtdb_blob::error::Error::MissingObject(_)) => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok((strays, BTreeSet::new()))
    }

    /// What `members`' claims and retirement records name, and their current roots; or the members whose state could
    /// not be read.
    async fn accounted(&self, members: &BTreeSet<Uuid>) -> ((BTreeSet<ObjectKey>, BTreeSet<CatalogRoot>), BTreeSet<Uuid>) {
        let store = self.storage.store().as_ref();
        let collection = CollectionRecords::new(store);
        let (mut accounted, mut roots, mut unreadable) = (BTreeSet::new(), BTreeSet::new(), BTreeSet::new());
        for db in members.iter().copied() {
            let read: Result<()> = async {
                accounted.extend(collection.claims(db).await?.into_keys());
                for (_, record) in collection.retirements(db).await? {
                    accounted.extend(record.retired_keys().into_iter().chain(record.added_keys()));
                }
                if let Some(final_record) = collection.final_retirement(db).await? {
                    accounted.extend(final_record.retired_keys());
                }
                roots.extend(current_roots(store, db, collection.is_disposed(db).await?).await?);
                let probes = BranchProbes::new(self.storage);
                for (_, root) in probes.outgoing(db).await? {
                    let pages = probes.pages(root).await?;
                    futures::pin_mut!(pages);
                    while let Some(page) = pages.next().await { accounted.insert(page?); }
                }
                Ok(())
            }.await;
            if read.is_err() { unreadable.insert(db); }
        }
        ((accounted, roots), unreadable)
    }
}

/// One stored claim as the kernel's evidence.
fn claim_evidence(claim: &Claim) -> ClaimEvidence {
    ClaimEvidence {
        database: claim.db,
        claimant: match claim.claimant {
            Claimant::WriterEpoch(epoch) => ClaimantKind::WriterEpoch(epoch),
            Claimant::LogTail(at) => ClaimantKind::LogTail(at),
            Claimant::Rewrite(job) => ClaimantKind::Rewrite(job),
            Claimant::EraseJob { issuer, position } => ClaimantKind::EraseJob { issuer, position },
        },
        object: claim.object.clone(),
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
