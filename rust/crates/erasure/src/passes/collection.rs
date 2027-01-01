//! Collection (IDEAL §5): one database at a time, driven by the events that retire its files, never by a pass over
//! the domain. Several collectors may run for one database at once; no clock and no grace decide a deletion, and a
//! history pin stops protecting root objects once a keeper witness the collector fetched passes its expiry.
//!
//! - Each writer registers its retained roots under `roots/<db_id>`, before it publishes a new one, and records what
//!   each root retires under `collection/retired/<db_id>` ([`retirements`]) before its `RootPublish`.
//! - A pass reads the database's retirement records and upload tags.
//!   A reverse birth-root reference can lead to another reader only if its snapshot names the candidate object.
//!   The catalog pages that make this decision stay until the referring edge leaves.
//! - Earlier roots stall a record. At or past its position an ordinary record still needs a negative owner
//!   probe, since the candidate publication could have been interrupted or aborted.
//! - Before a deletion the collector rereads the registry and the relevant edges and checks their current roots.
//! - A root that leaves the registry is no longer walked; a read still on it restarts on its database's newest root
//!   once a file it needs has gone.
//! - A declared loss's database releases its roots once its `End` names a successor with a registered root of its own
//!   ([`Reclamation::release_lost`]): from then on its own roots are no longer current, and ordinary reachability takes
//!   what no live root reaches. Once its last child and fork edge are gone, disposal sweeps its prefixes and removes
//!   it from the lineage.
//! - Each object a pass deletes has every page punctured in its publication keyring, so no copy of it opens once the
//!   keyring's leases end, and a keyring goes once nothing it covers is left (IDEAL §5, GC step 5).
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod collection_w50_step;

use rtdb_reclaim_ledger::deadline::RetirementClock;
use rtdb_value::error::public;
use crate::storage::{DisposalStep, ErasureStorage};

use rtdb_store::ObjectRead;
use rtdb_gc::{
    catalog_candidates, checkpoint_step, claims_after::ClaimsAfter, collection_step, collection_w32_step, coverage, disposal_plan, disposed_log,
    end_run, loss::LossReleaseRefusal, pass_step::{self, Names}, reach::{self, BirthEdges, ReaderReads}, retirement_seals, ring_step,
    root_names::{self, Remembered, RootNames},
};
use rtdb_reclaim::CatalogRoot;
use rtdb_reclaim::{
    Abandoned, BirthReference, ClaimEvidence, ClaimantKind, Claims, CondemnedFamily, Coverage, DisposalVerdict, FamilyEvidence, FamilyKept,
    ImportWindow, KeepReason, MissingEvidence, OtherMember, ReachEvidence, ReachReaders, RemovalDecision, RootSet, Word, decide_abandoned, decide_object_removal_from_reach,
    decide_swap_discard,
};
use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
    future::ready,
    sync::{Arc, PoisonError},
    time::Duration,
};

use rtdb_storage_encoding::coord::{DatabaseId, Lsn};
use futures::StreamExt;
use rtdb_fold_persisted::durable_roots;
use rtdb_catalog::page_names::{database_id, page_directory};
use rtdb_fold_persisted::catalog::{BoundedCatalog, PageCache, reachable_index_pages, reachable_pages, recorded_pages};
use rtdb_catalog::Successors;
use rtdb_blob::{Dated, Listing, Observed, ReadSince, Walked};
use rtdb_unit_contract::key::ObjectKey;
use rtdb_unit_contract::error::Error as StorageError;
use rtdb_keys::keyrings::{KeptRing, KeyringRegions, Unnamed};
use rtdb_reclaim::counted_roots::Counted;
use rtdb_reclaim::{Look, NameEvidence, RingClaims, RingKept};
use rtdb_unit_contract::recovery_point::{Reached, Recorded, Shipment};
use rtdb_unit_store::{retirement::{RetirementProbe, RetirementState, Retired}, unit_store::UnitStore};
use {rtdb_value::{error::{Anomaly, BusyKind, Kind, Result}, timestamp::Timestamp}, rtdb_storage_encoding::object::ObjectRef, rtdb_keys::names::KeyringId, rtdb_keys::names::UnitSeal};
use rtdb_fold_contract::restorable_floor::RestorableFloor;
use rtdb_fold_persisted::{domain_reclaim::EndedDatabase};
use rtdb_log::{DurableRoot, MutationError, RtdbLog, State, StorageRefusal};
use rtdb_writer_retention::standing::{DatabaseStanding, End, Phase, RaisedFloor};
use uuid::Uuid;

use super::{collector::Collector, erasure::{LineageScope, PrimarySuccessors, WalkNames, images::holder, upload_claim}};
use rtdb_reclaim_ledger::collection::{
    Claim, CollectionRecords, ContinuedLoss, DisposalEnd, DisposalSettled, FinalRetirement, LeaseScope, PublishedRoot, RegisteredRoot,
    RetiredObject, Retirement, RetirementSettlement, RootRegister, Tombstone, TrimBasis, TrimEvidence, TrimRefusal,
    fold_inventory_names, inventory_names,
};
use rtdb_unit_contract::writer_kind::EndMark;
use rtdb_unit_store::{ending, publication::claims::{ClaimName, Claimant}};
use rtdb_unit_store::{lineage, lineage::MAX_CLOSURE_MEMBERS, lineage::REACH_ENTRIES, lineage::reach_limit, birth_records};
use rtdb_fold_persisted::catalog::roots::FollowedSuccessors;

mod root_objects;
mod late_erase;
mod family_points;
mod rooted;
mod unrooted_uploads;
mod history_floor;
pub use history_floor::HistoryWriter;
mod erase_retirement;
mod last_word;
pub(super) mod disposal_evidence;

use disposal_evidence::Ending;
use rooted::{RootCustody, Rooted};
use family_points::FamilyPoints;

use rtdb_catalog::page_names::root_ref;


const OBJECTS: &str = "~objects";

#[derive(Clone, Copy)]
enum KeyringCollection {
    UploadClaim,
    RecordedRetirement,
    PuncturedObjects,
}

/// One pass over one database. A scope joins the set only after its witnessed
/// CAS succeeds. Consuming the set samples again after the last retirement.
struct RetirementLeases {
    db: Uuid,
    recorded: BTreeSet<LeaseScope>,
}

impl RetirementLeases {
    fn new(db: Uuid) -> Self {
        Self { db, recorded: BTreeSet::new() }
    }

    async fn prepare(&mut self, owner: &Reclamation<'_>, scopes: &[LeaseScope]) -> Result<()> {
        let scopes = LeaseScope::covering(scopes);
        let missing: BTreeSet<_> = scopes.iter().copied().filter(|s| !self.recorded.contains(s)).collect();
        Self::write(owner, self.db, &missing).await?;
        self.recorded.extend(missing);
        Ok(())
    }

    async fn finish(self, owner: &Reclamation<'_>) -> Result<()> {
        Self::write(owner, self.db, &self.recorded).await
    }

    async fn write(owner: &Reclamation<'_>, db: Uuid, scopes: &BTreeSet<LeaseScope>) -> Result<()> {
        if !ring_step::needs_lease_write(scopes.is_empty()) {
            return Ok(());
        }
        let scopes: Vec<_> = scopes.iter().copied().collect();
        CollectionRecords::new(owner.storage.store().as_ref()).witness_retirement(db, &scopes, &owner.time).await
    }
}

enum Puncture {
    Recorded(UnitSeal),
    Settled,
}

/// What the claims of an issuer say of the keyrings of its discarded uploads, once the names of those were closed.
pub(super) struct DiscardedRings(Listing<BTreeMap<KeyringId, bool>>);

impl DiscardedRings {
    /// Only a ring of the discard has an answer, even when the issuer has no other claims.
    pub(super) fn claims_on(&self, ring: KeyringId) -> Option<RingClaims> {
        self.0.get(&ring).map(|&others| RingClaims::read(others, self.0.answered()))
    }
}

/// All lease renewals of the exact uploads in one discard.
/// Each batch checks exclusive ownership and the last listing checks for claims on the same rings.
pub(super) struct DiscardClaims<'a> {
    original: &'a [ClaimName],
    by_ring: Vec<&'a ClaimName>,
}

impl<'a> DiscardClaims<'a> {
    pub(super) fn of(original: &'a [ClaimName]) -> Self {
        let mut by_ring: Vec<_> = original.iter().collect();
        by_ring.sort_unstable_by(|a, b| Self::identity(a).cmp(&Self::identity(b)));
        Self { original, by_ring }
    }

    fn identity(claim: &ClaimName) -> (&Option<KeyringId>, &ObjectKey, &Uuid, &Claimant) {
        (&claim.ring, &claim.object, &claim.database, &claim.claimant)
    }

    fn owns(&self, owner: &ClaimName) -> bool {
        let wanted = Self::identity(owner);
        let index = self.by_ring.partition_point(|own| Self::identity(own) < wanted);
        self.by_ring.get(index).is_some_and(|own| ring_step::swap_claim_matches_owned(
            owner.database == own.database, owner.claimant == own.claimant, owner.ring == own.ring, owner.object == own.object,
        ))
    }

    /// Renewals are separate ownership evidence but require just one physical operation per ring and name.
    fn distinct(names: &[&'a ClaimName]) -> impl Iterator<Item = &'a ClaimName> {
        names.chunk_by(|a, b| a.ring == b.ring && a.object == b.object).filter_map(|group| group.first().copied())
    }

    pub(super) fn uploads(&self) -> impl Iterator<Item = &'a ClaimName> {
        Self::distinct(&self.by_ring)
    }

    pub(super) fn objects_on(&self, ring: KeyringId) -> impl Iterator<Item = &'a ObjectKey> {
        let first = self.by_ring.partition_point(|claim| claim.ring < Some(ring));
        let (_, tail) = self.by_ring.split_at(first);
        let count = tail.partition_point(|claim| claim.ring == Some(ring));
        Self::distinct(tail.split_at(count).0).map(|claim| &claim.object)
    }
}

/// One name needs a nonempty set of exact owners that all agree on its ring.
#[derive(Clone, Copy)]
enum SwapOwners {
    Missing,
    Owned(Option<KeyringId>),
    Contested,
}

impl SwapOwners {
    fn note(&mut self, claims: &DiscardClaims<'_>, owner: &ClaimName) {
        let agrees = match *self {
            Self::Missing => true,
            Self::Owned(ring) => ring == owner.ring,
            Self::Contested => return,
        };
        *self = if agrees && claims.owns(owner) { Self::Owned(owner.ring) } else { Self::Contested };
    }
}

/// All rings claiming an object inherit all its scopes.
/// Keep a lone scope inline and defer the union of shared groups until this ring is settled.
#[derive(Default)]
enum RingScopes {
    #[default]
    Empty,
    One(LeaseScope),
    Shared(Arc<BTreeSet<LeaseScope>>),
    Many { local: BTreeSet<LeaseScope>, shared: Vec<Arc<BTreeSet<LeaseScope>>> },
}

impl RingScopes {
    fn pair(first: LeaseScope, second: LeaseScope) -> Self {
        if first == second { return Self::One(first); }
        Self::Many { local: BTreeSet::from([first, second]), shared: Vec::new() }
    }

    fn record(&mut self, scope: LeaseScope) {
        match self {
            Self::Empty => *self = Self::One(scope),
            Self::One(first) => *self = Self::pair(*first, scope),
            Self::Shared(group) => {
                if !group.contains(&scope) { *self = Self::Many { local: BTreeSet::from([scope]), shared: vec![Arc::clone(group)] }; }
            }
            Self::Many { local, .. } => { local.insert(scope); }
        }
    }

    fn share(&mut self, group: &Arc<BTreeSet<LeaseScope>>) {
        match self {
            Self::Empty => *self = Self::Shared(Arc::clone(group)),
            Self::One(first) => *self = Self::Many { local: BTreeSet::from([*first]), shared: vec![Arc::clone(group)] },
            Self::Shared(first) => *self = Self::Many { local: BTreeSet::new(), shared: vec![Arc::clone(first), Arc::clone(group)] },
            Self::Many { shared, .. } => shared.push(Arc::clone(group)),
        }
    }
}

impl IntoIterator for RingScopes {
    type Item = LeaseScope;
    type IntoIter = std::vec::IntoIter<LeaseScope>;

    fn into_iter(self) -> Self::IntoIter {
        match self {
            Self::Empty => Vec::new(),
            Self::One(scope) => vec![scope],
            Self::Shared(group) => group.iter().copied().collect(),
            Self::Many { mut local, shared } => {
                for group in shared { local.extend(group.iter().copied()); }
                local.into_iter().collect()
            }
        }.into_iter()
    }
}

#[derive(Default)]
struct RingWork {
    scopes: RingScopes,
    objects: BTreeMap<ObjectKey, Puncture>,
}

enum Release<'a> {
    Deleted(Retired, &'a [Claim]),
    /// The object was not stored once its name was closed. [`Reclamation::puncture_retired`] deletes it again before it
    /// releases the claims.
    Missing(&'a [Claim]),
    /// The object that is stored and rooted was sealed under another keyring than these claims name. The uploads that
    /// they name were beaten to the name, or never answered.
    Beaten(Cow<'a, [Claim]>),
}

impl Release<'_> {
    fn claims(&self) -> &[Claim] {
        match self {
            Release::Deleted(_, claims) | Release::Missing(claims) => claims,
            Release::Beaten(claims) => claims,
        }
    }
}

/// A claim owns both the object's name and the claim's own key.
/// Borrow the first run until a second needs appending in listing order.
fn append_claims<'a>(group: &mut Cow<'a, [Claim]>, run: &'a [Claim]) {
    if group.is_empty() { *group = Cow::Borrowed(run); }
    else { group.to_mut().extend_from_slice(run); }
}

fn partition_claims<'a>(
    mut claims: &'a [Claim], take: impl Fn(&Claim) -> bool, mut rejected: impl FnMut(&'a [Claim]),
) -> Cow<'a, [Claim]> {
    let mut taken: Cow<'a, [Claim]> = Cow::Borrowed(&[]);
    while let Some((first, tail)) = claims.split_first() {
        let included = take(first);
        let end = 1 + tail.iter().take_while(|claim| take(claim) == included).count();
        let (run, rest) = claims.split_at(end);
        if included { append_claims(&mut taken, run); }
        else { rejected(run); }
        claims = rest;
    }
    taken
}

/// The claims of `claims` that the stored object's `seal` answers for, and those of uploads under other keyrings.
fn by_seal(seal: Option<UnitSeal>, claims: &[Claim]) -> (Cow<'_, [Claim]>, Cow<'_, [Claim]>) {
    let mut beaten: Cow<'_, [Claim]> = Cow::Borrowed(&[]);
    let answered = partition_claims(claims, |claim| {
        let same_ring = claim.ring.is_some_and(|ring| seal.is_some_and(|seal| seal.ring() == ring));
        ring_step::claim_matches_seal(claim.ring.is_some(), same_ring)
    }, |run| append_claims(&mut beaten, run));
    (answered, beaten)
}

/// Refuses claims on another object than the one whose end or holder was shown.
fn require_claims_of(object: &ObjectKey, claims: &[Claim]) -> Result<()> {
    match claims.iter().find(|claim| claim.object != *object) {
        Some(other) => Err(StorageError::ConflictingObject(other.object.to_string()).into()),
        None => Ok(()),
    }
}

#[derive(Default)]
struct RingResult {
    retired: BTreeSet<KeyringId>,
    unopened: BTreeSet<(KeyringId, ObjectKey)>,
}

struct RetirementBatch<'a> {
    leases: RetirementLeases,
    rings: BTreeMap<KeyringId, RingWork>,
    releases: Vec<Release<'a>>,
}

impl<'a> RetirementBatch<'a> {
    fn new(db: Uuid) -> Self {
        Self { leases: RetirementLeases::new(db), rings: BTreeMap::new(), releases: Vec::new() }
    }

    fn ring(&mut self, ring: KeyringId, scopes: &[LeaseScope]) -> &mut RingWork {
        let work = self.rings.entry(ring).or_default();
        for &scope in scopes { work.scopes.record(scope); }
        work
    }

    fn orphan(&mut self, release: Release<'a>, scopes: &[LeaseScope]) {
        let mut rings = distinct_claim_values(release.claims().iter().filter_map(|claim| claim.ring)).peekable();
        let first = rings.next();
        let shared = (scopes.len() > 1 && rings.peek().is_some())
            .then(|| Arc::new(scopes.iter().copied().collect::<BTreeSet<_>>()));
        for ring in first.into_iter().chain(rings) {
            match &shared {
                Some(group) => self.rings.entry(ring).or_default().scopes.share(group),
                None => { self.ring(ring, scopes); }
            }
        }
        self.releases.push(release);
    }

    /// Hands over the claims that [`Reclamation::release_rooted`] keeps for the object stored under `seal`.
    fn beaten(&mut self, seal: Option<UnitSeal>, claims: &'a [Claim]) {
        let (_, beaten) = by_seal(seal, claims);
        if !beaten.is_empty() {
            let scopes = claim_lease_scopes(&beaten);
            self.orphan(Release::Beaten(beaten), &scopes);
        }
    }
}

fn require_regional_collection(ring: KeyringId, collection: KeyringCollection, regions: KeyringRegions) -> Result<()> {
    let key = || format!("keyring {}", rtdb_reclaim_ledger::collection::hex(&ring.keyring));
    match (collection, regions) {
        (_, KeyringRegions::Retired)
        | (KeyringCollection::PuncturedObjects, KeyringRegions::Live) => Ok(()),
        (_, KeyringRegions::Absent) => Err(StorageError::UnitKeyMissing { key: key() }.into()),
        (_, KeyringRegions::Behind) => Err(StorageError::KeyHomeBusy {
            key: key(),
            message: "The recovery region has not settled the keyring's collection".into(),
        }.into()),
        (_, KeyringRegions::Live) => Err(StorageError::KeyHomeConflict { key: key() }.into()),
    }
}

/// How long after a pass that found a silent erase ledger the next one says so again. No writer is needed for that, and a
/// parked database is told of too. The alert looks back one hour.
pub(super) const SILENT_LEDGER_REPEAT: std::time::Duration = std::time::Duration::from_secs(10 * 60);

/// What one collection pass of a database did.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Collected {
    pub deleted: usize,
    /// Retirement records, orphaned uploads and disposing children needing another visit.
    pub pending: usize,
    /// When the next evidence pack below the floor stops answering retries, if one still does. It is not pending work: the
    /// pack holds no rows and keeps no certification waiting. A ledger that reads as empty asks for a pass as well ([`SILENT_LEDGER_REPEAT`]).
    pub revisit: Option<Timestamp>,
}

impl Collected {
    fn count(&mut self, other: &Self) {
        let (deleted, pending) = ring_step::add_collected_counts(self.deleted, self.pending, other.deleted, other.pending);
        self.deleted = deleted;
        self.pending = pending;
    }
}

/// What a database's collection audit read. It never deletes or starts a pass.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Audit {
    pub members: BTreeSet<Uuid>,
    pub retirements: BTreeMap<Uuid, usize>,
    /// Physical bytes observed for distinct ordinary retirement and upload candidates.
    /// None when incomplete. This is neither reclaimable space nor a deletion receipt.
    pub retained_candidate_bytes: Option<u64>,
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

/// The patches of an ended issuer, by whether somebody still reads them.
struct PatchReaders {
    unread: BTreeSet<ObjectKey>,
    /// Whether at least one patch has a reader, or could not be judged.
    read: bool,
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

enum HeaderSeal {
    Sealed(UnitSeal),
    MissingOrPlain,
    Damaged,
}

struct SweepWork<'a> {
    patches: &'a BTreeSet<ObjectKey>,
    seals: BTreeMap<&'a ObjectKey, UnitSeal>,
    batch: RetirementBatch<'static>,
    count: usize,
    kept: bool,
    root_remains: bool,
    reached: Vec<ObjectKey>,
}

pub(crate) fn micros(duration: Duration) -> i64 { ring_step::saturating_micros(duration.as_micros()) }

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
    Ok(if lineage::has_root(store, db_id).await? || records.has_final_retirement(db_id).await? { Disposal::Undisposed } else { Disposal::Absent })
}

/// The capability a disposal needs. Without it the tombstone would go and leave the keys of the series behind it, which
/// nothing would look for again.
fn series_retirement(retirement: Option<&rtdb_keys::KeyRetirement>) -> Result<&rtdb_keys::KeyRetirement> {
    retirement.ok_or_else(|| Anomaly::from_code(crate::errors::DISPOSAL_WITHOUT_RETIREMENT,
        "This process cannot destroy the key series of a database, so it cannot dispose of one"))
}

/// The other members of a family, as [`OtherMember::judge`] takes them.
struct FamilySeen {
    members: Vec<rtdb_reclaim::MemberSeen>,
    /// The list was the same once each of them had been read.
    whole: bool,
}

/// Why the disposal of a family's last member leaves the lineage key.
enum FamilyWait {
    /// A database of the family can still be imported until then.
    Until(Timestamp),
    /// Another member came. The key goes with that one.
    Member,
}

/// One reading of a database by a pass: what its cell records, how its log stands, and the root that the log goes on from.
pub(crate) struct SeenDatabase {
    pub(crate) database: Uuid,
    pub(crate) standing: DatabaseStanding,
    pub(crate) state: State,
    pub(crate) root: Option<DurableRoot>,
}

impl SeenDatabase {
    /// Whether the log takes no more records for good. The log can know it before the cell does.
    pub(crate) fn ended(&self) -> bool { matches!(self.state, State::Closed { .. } | State::Lost { .. }) }

    /// The root that the database is parked on. It counts only where the log names the same image twice.
    pub(crate) fn parked_root(&self) -> Option<&DurableRoot> {
        let State::Parked { through, digest } = &self.state else { return None };
        self.root.as_ref().filter(|root| collection_w50_step::same_parked_root(
            root.cursor().database() == DatabaseId::from(self.database), root.cursor().through() == *through, root.digest() == *digest,
        ))
    }

    pub(crate) fn floor(&self) -> RestorableFloor {
        self.standing.floor.map_or_else(RestorableFloor::default, |floor| {
            RestorableFloor { position: floor.position.0, time_micros: floor.time_micros }
        })
    }
}

pub struct Reclamation<'a> {
    storage: &'a ErasureStorage,
    time: Arc<dyn RtdbLog>,
    retirement: Option<&'a rtdb_keys::KeyRetirement>,
}

/// The erasure band's passive collection and disposal executor over the asking domain,
/// holding Pass L's non-`Clone` [`rtdb_keys::KeyRetirement`] capability by value for disposal key-series destruction.
/// Objects are retired through the [`ErasureStorage`] each pass runs over, which holds the domain's object retirement.
pub struct ByReachability {
    retirement: Option<rtdb_keys::KeyRetirement>,
    /// Each database's physical removal against its deadlines, which the domain's removal job writes and its writers read.
    behind: Arc<rtdb_catalog::ErasureBehindRegistry>,
}

impl ByReachability {
    /// Production disposer/collector holding the key service's sole retirement capability by value (Pass D X13-p).
    pub fn new(retirement: rtdb_keys::KeyRetirement) -> Self {
        Self { retirement: Some(retirement), behind: Arc::default() }
    }

    /// An executor that can destroy no key series, for a process that only reads. It refuses to dispose of a database.
    pub fn without_retirement() -> Self {
        Self { retirement: None, behind: Arc::default() }
    }

    /// The collection passes over `storage`, with the capability of this executor.
    pub fn reclamation<'a>(&'a self, storage: &'a ErasureStorage, time: Arc<dyn RtdbLog>) -> Reclamation<'a> {
        Reclamation::over(storage, time).with_retirement_opt(self.retirement.as_ref())
    }

    /// The standing of every database's physical removal, shared with the domain's removal job (SHARD-v2 §5.1 K11).
    pub fn behind(&self) -> &Arc<rtdb_catalog::ErasureBehindRegistry> { &self.behind }

    /// [`Self::dispose_ordered`] by a caller that has no order at hand. An unknown order counts as a hold, so a drop whose
    /// generations are not all certified is kept.
    pub async fn dispose(&self, storage: &ErasureStorage, log: &Arc<dyn RtdbLog>, ended: EndedDatabase) -> Result<DisposalStep> {
        self.dispose_ordered(storage, log, ended, crate::DropOrder::unknown()).await
    }

    async fn finish_disposed_ok(
        storage: &ErasureStorage, reclamation: &Reclamation<'_>, db: Uuid, progress: DisposalProgress,
    ) -> Result<DisposalStep> {
        match progress {
            DisposalProgress::Remaining { until } => Ok(DisposalStep::Remaining { until }),
            DisposalProgress::Gone(_) => {
                let has_children = !lineage::disposing_children(storage.store().as_ref(), db).await?.is_empty();
                Ok(match disposal_plan::judge_disposed_progress(true, has_children) {
                    disposal_plan::DisposedOutcome::Gone => DisposalStep::Gone,
                    disposal_plan::DisposedOutcome::RemainingChildren | disposal_plan::DisposedOutcome::RemainingUntil =>
                        DisposalStep::Remaining { until: reclamation.next_disposal_pass() },
                })
            }
        }
    }

    fn finish_disposed_err(storage: &ErasureStorage, db: Uuid, error: Anomaly) -> Result<DisposalStep> {
        let kind = disposal_plan::judge_disposed_error(
            error.has_detail(public::UNCERTIFIED_COVERAGE),
            error.code == rtdb_gc::errors::DISPOSAL_AWAIT,
            error.has_detail(public::NOT_DISPOSED),
            error.has_detail(public::DISPOSED_MARK_LOST),
        );
        match kind {
            disposal_plan::DisposedErrorKind::Defer => Ok(DisposalStep::Deferred),
            disposal_plan::DisposedErrorKind::Propagate => {
                if let Some(incident) = damage_told(db, &error) { incident.raise(storage.incidents()); }
                Err(error)
            }
        }
    }

    async fn finish_dispose_ordered(
        storage: &ErasureStorage, reclamation: &Reclamation<'_>, db: Uuid, disposed: Result<DisposalProgress>,
    ) -> Result<DisposalStep> {
        match disposed {
            Ok(progress) => Self::finish_disposed_ok(storage, reclamation, db, progress).await,
            Err(error) => Self::finish_disposed_err(storage, db, error),
        }
    }

    /// Advances the disposal of the database whose log `ended`, on what `order` decided about legal holds.
    pub async fn dispose_ordered(
        &self, storage: &ErasureStorage, log: &Arc<dyn RtdbLog>, ended: EndedDatabase, order: crate::DropOrder<'_>,
    ) -> Result<DisposalStep> {
        let retirement = series_retirement(self.retirement.as_ref())?;
        let database = ended.database();
        let reclamation = Reclamation::over(storage, Arc::clone(log)).with_retirement(retirement);
        let collector = Collector::over(storage, Arc::clone(log));
        if let Some(until) = collector.retained_disposal_until(ended).await {
            return Self::held_disposal(&collector, ended, &order, until).await;
        }
        let disposed = async {
            // Named before anything is destroyed, since the sweep forgets which family the database belongs to.
            collector.name_lost_regions(database).await?;
            reclamation.settle_birth_attempts(database).await?;
            if let Some((_, lost)) = reclamation.predecessor_loss(database).await? {
                reclamation.release_lost_to_dropped(lost, ended).await?;
            }
            collector.drive_disposal(ended, order, retirement).await
        }.await;
        Self::finish_dispose_ordered(storage, &reclamation, database, disposed).await
    }

    async fn held_disposal(
        collector: &Collector, ended: EndedDatabase, order: &crate::DropOrder<'_>, until: Timestamp,
    ) -> Result<DisposalStep> {
        // The hold keeps this database's data. An erase owed to living relatives does not wait for it.
        match collector.settle_issuer(ended, order).await {
            Ok(_) => Ok(DisposalStep::Remaining { until }),
            Err(error) if error.has_detail(public::UNCERTIFIED_COVERAGE) => Ok(DisposalStep::Deferred),
            Err(error) => Err(error),
        }
    }

    /// The pending hold precedes this walk. Use the same physical closure as
    /// collection, including objects absent from the writer's incremental delta.
    pub async fn admit_pending(&self, storage: &ErasureStorage, db: Uuid, through: u64, digest: [u8; 32]) -> Result<()> {
        let cache = crate::storage::page_cache(storage.options());
        let store = storage.store().as_ref();
        visit_catalog_objects(storage, &[db_root(db, through, digest)], Names::Current, &cache, |Reached { key, .. }| async move {
            store.admit_object(&key).await?;
            store.head_fresh(&key).await?;
            Ok(true)
        }).await?.whole().map(drop)
    }

    /// Fires the database's retained collection work and audits that same database.
    pub fn collect_parked<'a>(
        &'a self, storage: &'a ErasureStorage, log: &'a Arc<dyn RtdbLog>, db: Uuid,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Collected>> + Send + 'a>> {
        Box::pin(async move {
        let reclamation = Reclamation::over(storage, Arc::clone(log)).with_retirement_opt(self.retirement.as_ref());
        let mut collected = reclamation.collect_db(db).await?;
        match reclamation.audit(db).await {
            Ok(audit) => report(storage.domain().as_str(), db, &audit),
            Err(error) => tracing::warn!(domain = storage.domain().as_str(), database = %db,
                code = error.code.name, "A collection audit failed"),
        }
        if let Some((lost, loss)) = reclamation.predecessor_loss(db).await? {
            Self::account_loss(&reclamation, lost, loss, &mut collected).await?;
        }
        Ok(collected)
        })
    }

    async fn account_loss(
        reclamation: &Reclamation<'_>, lost: Uuid, loss: ContinuedLoss, collected: &mut Collected,
    ) -> Result<()> {
        match reclamation.release_lost(loss).await {
            Ok(predecessor) => {
                collected.deleted += predecessor.deleted;
                collected.pending += predecessor.pending;
                collected.pending += usize::from(reclamation.lost_retirement_pending(loss).await?);
            }
            Err(LossReleaseRefusal::Await(
                rtdb_reclaim::AwaitReason::SuccessorUnrooted { .. } | rtdb_reclaim::AwaitReason::UncertifiedCoverage
                | rtdb_reclaim::AwaitReason::LineageHoldsRemain,
            )) => collected.pending += 1,
            Err(error) => return Err(error.into_anomaly(lost)),
        }
        Ok(())
    }

    pub fn close_fork_edge<'a>(&'a self, storage: &'a ErasureStorage, log: &'a Arc<dyn RtdbLog>, parent: Uuid, child: Uuid) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<bool>> + Send + 'a>> {
        Box::pin(async move {
            Reclamation::over(storage, Arc::clone(log)).with_retirement_opt(self.retirement.as_ref()).close_fork_edge(parent, child).await
        })
    }

    pub fn close_fork_edge_attempt<'a>(
        &'a self, storage: &'a ErasureStorage, log: &'a Arc<dyn RtdbLog>, parent: Uuid, child: Uuid, attempt: Uuid, lower: rtdb_domain::lapse::WitnessedLower,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<bool>> + Send + 'a>> {
        Box::pin(async move {
            Reclamation::over(storage, Arc::clone(log))
                .with_retirement_opt(self.retirement.as_ref())
                .close_fork_edge_attempt(parent, child, attempt, lower)
                .await
        })
    }

    pub async fn page_unfinished_drop(&self, storage: &ErasureStorage, time: &Arc<dyn RtdbLog>, db: Uuid, deadline: Option<Timestamp>) {
        Collector::over(storage, time.clone()).page_unfinished_drop(db, deadline).await;
    }

    /// Whether what the cut-off writer of the disposed `db` stored after the last sweep is destroyed, once it can store no more.
    pub async fn clear_late_writes(
        &self, storage: &ErasureStorage, time: &Arc<dyn RtdbLog>, db: Uuid, settled: &rtdb_reclaim_ledger::collection::DisposalSettled,
    ) -> Result<bool> {
        let now = time.observe().await?;
        Ok(Collector::over(storage, time.clone()).clear_late_writes(db, settled, now).await?.is_some())
    }

    pub async fn page_kept_suspension(&self, storage: &ErasureStorage, time: &Arc<dyn RtdbLog>, db: Uuid, end: u64, erase_by: Timestamp) {
        super::erasure::raise_if_suspended_segment_late(storage.incidents(), time, db, end, erase_by).await;
    }

    pub async fn collect(
        &self, storage: &ErasureStorage, log: &Arc<dyn RtdbLog>, database: Uuid,
    ) -> Result<()> {
        let reclamation = Reclamation::over(storage, Arc::clone(log)).with_retirement_opt(self.retirement.as_ref());
        let Some(seen) = reclamation.look(database).await? else { return Ok(()) };
        reclamation.collect_confirmed(&seen).await.map(drop)
    }


    pub async fn run_erasures(&self, storage: &ErasureStorage, time: &Arc<dyn RtdbLog>, issuer: Uuid) -> Result<()> {
        Collector::over(storage, time.clone()).run_erasures(issuer).await.map(drop)
    }

    pub fn followed_successors(&self, store: Arc<UnitStore>, units: UnitStore, database: Uuid) -> Arc<dyn FollowedSuccessors> {
        Arc::new(LineageScope::new(store, units, database))
    }

    pub fn successors_through(&self, store: Arc<UnitStore>, units: UnitStore, database: Uuid, chain: &[Uuid]) -> Arc<dyn Successors> {
        Arc::new(PrimarySuccessors::resolved(store, units, database, chain))
    }
}

/// The successors the domain's erase jobs recorded, which a worker's jobs and every database's heads read files through.
impl rtdb_fold_persisted::catalog::roots::SuccessorSource for ByReachability {
    fn followed_successors(&self, store: Arc<UnitStore>, units: UnitStore, database: Uuid) -> Arc<dyn FollowedSuccessors> {
        ByReachability::followed_successors(self, store, units, database)
    }

    fn successors_through(&self, store: Arc<UnitStore>, units: UnitStore, database: Uuid, chain: &[Uuid]) -> Arc<dyn Successors> {
        ByReachability::successors_through(self, store, units, database, chain)
    }
}

/// Generation certified by `database`'s newest readable stored cold root (`Some(0)` for a birth root or unreadable stored
/// root object, which is still stored and certifies no generation).
pub(super) async fn newest_rooted(store: &UnitStore, database: Uuid) -> Result<Option<u64>> {
    use durable_roots::ColdRoot;
    let newest = durable_roots::newest_readable(store, database).await?;
    Ok(collection_w50_step::root_generation(newest.map(|root| match root {
        Ok(ColdRoot::Root(root)) => Some(root.through.0),
        // Every birth root lies at position zero of its own log. A root object that does not open is still stored, and it
        // certifies no generation.
        Ok(ColdRoot::Fork(_) | ColdRoot::Empty { .. } | ColdRoot::Imported(_)) | Err(_) => None,
    })))
}

async fn disposing_coverage(store: &UnitStore, domain: &str, log: &dyn RtdbLog, database: Uuid) -> Result<Coverage> {
    let rooted = newest_rooted(store, database).await?;
    coverage::disposing(store, domain, database, log, rooted).await
}

fn report(domain: &str, db: uuid::Uuid, audit: &Audit) {
    tracing::info!(domain, database = %db, members = audit.members.len(),
        retained_candidate_bytes = ?audit.retained_candidate_bytes,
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
    pub fn over(storage: &'a ErasureStorage, time: Arc<dyn RtdbLog>) -> Self {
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
pub(super) struct DbRoot {
    db: Uuid,
    root: ObjectRef,
}

pub(super) async fn live_relative_reads(
    storage: &ErasureStorage, time: Arc<dyn RtdbLog>, member: Uuid, keys: &[ObjectKey],
) -> Result<BTreeSet<ObjectKey>> {
    if keys.is_empty() {
        return Ok(BTreeSet::new());
    }
    let reclamation = Reclamation::over(storage, time);
    let mut family = Reachability::of(&reclamation, member).await?;
    let mut shared = BTreeSet::new();
    for key in keys {
        let reader = family.reader(member, key, ReachReaders::Live).await?;
        if collection_w50_step::relative_reads(reader.map(|db| db == member)) {
            shared.insert(key.clone());
        }
    }
    Ok(shared)
}

/// Visit all authenticated names even if the caller needs only membership for a few of them.
pub(super) async fn reach_catalogs_in(
    storage: &ErasureStorage,
    roots: &[DbRoot],
    reachable: &mut (impl Extend<ObjectKey> + Send),
) -> Result<()> {
    let cache = crate::storage::page_cache(storage.options());
    let mut names_cache = BTreeMap::new();
    reach_catalogs_with_cache(storage, roots, &mut |key| reachable.extend([key]), &cache, &mut names_cache).await
}

async fn reach_catalogs_with_cache(
    storage: &ErasureStorage,
    roots: &[DbRoot],
    visit: &mut (dyn FnMut(ObjectKey) + Send),
    cache: &Arc<PageCache>,
    names_cache: &mut BTreeMap<Uuid, rtdb_keys::lineage::ObjectNameKey>,
) -> Result<()> {
    visit_catalog_objects_with_names(storage, roots, Names::Current, cache, names_cache, |object| {
        visit(object.key);
        ready(Ok(true))
    }).await?.whole().map(drop)
}

/// Whether a page of a catalog went, by the error that its read gave. A removal can puncture the page and stop before
/// it deletes the page. The next pass then meets a page without its key, and has to get past it to delete it.
fn birth_page_went(error: &Anomaly) -> bool {
    collection_w50_step::page_gone(
        error.code == rtdb_unit_contract::error::MISSING_OBJECT,
        error.code == rtdb_unit_contract::error::UNIT_UNREADABLE,
    )
}

fn passes(follow: Names, error: &Anomaly) -> bool {
    pass_step::page_gap(follow, is_damaged(error), birth_page_went(error))
}

/// Visits authenticated object names. A visitor that found positive reach evidence can end the walk early, and the
/// answer is then `false`. A walk that met an object it could not follow is gapped: what it did not visit is unknown.
async fn visit_catalog_objects<F>(
    storage: &ErasureStorage,
    roots: &[DbRoot],
    follow: Names,
    cache: &Arc<PageCache>,
    visit: impl FnMut(Reached) -> F + Send,
) -> Result<Walked<bool, Anomaly>>
where F: Future<Output = Result<bool>> + Send,
{
    let mut names_cache = BTreeMap::new();
    visit_catalog_objects_with_names(storage, roots, follow, cache, &mut names_cache, visit).await
}

async fn visit_catalog_objects_with_names<F>(
    storage: &ErasureStorage,
    roots: &[DbRoot],
    follow: Names,
    cache: &Arc<PageCache>,
    names_cache: &mut BTreeMap<Uuid, rtdb_keys::lineage::ObjectNameKey>,
    mut visit: impl FnMut(Reached) -> F + Send,
) -> Result<Walked<bool, Anomaly>>
where F: Future<Output = Result<bool>> + Send,
{
    let mut gap = None;
    for DbRoot { db, root } in roots {
        let names = cached_names(storage, *db, names_cache).await?;
        let walked = visit_named_root(storage, root, names, cache, follow, &mut gap, &mut visit).await;
        if !continue_walk(walked, follow, &mut gap)? { return Ok(Walked::new(false, gap)); }
    }
    Ok(Walked::new(true, gap))
}

async fn cached_names(
    storage: &ErasureStorage, db: Uuid, cache: &mut BTreeMap<Uuid, rtdb_keys::lineage::ObjectNameKey>,
) -> Result<rtdb_keys::lineage::ObjectNameKey> {
    if let Some(names) = cache.get(&db) { return Ok(names.clone()); }
    let names = storage.object_names(db).await?;
    cache.insert(db, names.clone());
    Ok(names)
}

fn continue_walk(walked: Result<bool>, follow: Names, gap: &mut Option<Anomaly>) -> Result<bool> {
    match walked {
        Ok(more) => Ok(more),
        Err(error) if passes(follow, &error) => {
            gap.get_or_insert(error);
            Ok(true)
        }
        Err(error) => Err(error),
    }
}

async fn visit_root_pages<F>(
    storage: &ErasureStorage, root: &ObjectRef, names: rtdb_keys::lineage::ObjectNameKey, cache: &Arc<PageCache>,
    follow: Names, mut visit: &mut (impl FnMut(Reached) -> F + Send),
) -> Result<bool>
where F: Future<Output = Result<bool>> + Send,
{
    let pages = recorded_pages(*root, storage.store().clone(), names.clone(), Arc::clone(cache), storage.head_codec());
    futures::pin_mut!(pages);
    while let Some(page) = pages.next().await {
        if !visit(page?).await? { return Ok(false); }
    }
    if follow == Names::Birth { return Ok(true); }
    BoundedCatalog::visit_staging_objects(*root, storage.store().clone(), names, cache, storage.head_codec(), &mut visit).await
}

async fn visit_named_root<F>(
    storage: &ErasureStorage, root: &ObjectRef, names: rtdb_keys::lineage::ObjectNameKey, cache: &Arc<PageCache>,
    follow: Names, gap: &mut Option<Anomaly>, visit: &mut (impl FnMut(Reached) -> F + Send),
) -> Result<bool>
where F: Future<Output = Result<bool>> + Send,
{
    if !visit_root_pages(storage, root, names.clone(), cache, follow, visit).await? { return Ok(false); }
    let catalog = BoundedCatalog::install(*root, storage.store().clone(), names.clone(), Arc::clone(cache), storage.head_codec()).await?;
    if !visit_cold_files(storage, &catalog, follow, gap, visit).await? { return Ok(false); }
    visit_reachable_files(storage, root, names, cache, follow, gap, visit).await
}

async fn visit_reachable_files<F>(
    storage: &ErasureStorage, root: &ObjectRef, names: rtdb_keys::lineage::ObjectNameKey, cache: &Arc<PageCache>,
    follow: Names, gap: &mut Option<Anomaly>, visit: &mut (impl FnMut(Reached) -> F + Send),
) -> Result<bool>
where F: Future<Output = Result<bool>> + Send,
{
    let files = BoundedCatalog::reachable_files(*root, storage.store().clone(), names, Arc::clone(cache), storage.head_codec());
    futures::pin_mut!(files);
    while let Some(descriptor) = files.next().await {
        let descriptor = descriptor?;
        if !visit_descriptor(storage, &descriptor, follow, gap, visit).await? { return Ok(false); }
    }
    Ok(true)
}

async fn visit_cold_files<F>(
    storage: &ErasureStorage, catalog: &BoundedCatalog, follow: Names, gap: &mut Option<Anomaly>,
    visit: &mut (impl FnMut(Reached) -> F + Send),
) -> Result<bool>
where F: Future<Output = Result<bool>> + Send,
{
    if let Some(head) = storage.open_head(catalog)? {
        for summary in head.cold_index().tables().values().flat_map(|archive| &archive.manifests) {
            if !visit_manifest(storage, summary, follow, gap, visit).await? { return Ok(false); }
        }
    }
    Ok(true)
}

async fn visit_manifest<F>(
    storage: &ErasureStorage, summary: &rtdb_catalog::ColdManifestSummary, follow: Names, gap: &mut Option<Anomaly>,
    visit: &mut (impl FnMut(Reached) -> F + Send),
) -> Result<bool>
where F: Future<Output = Result<bool>> + Send,
{
    let recorded = Recorded::Opened(summary.manifest_sha256);
    if !visit(Reached { key: summary.manifest_key.clone(), recorded }).await? { return Ok(false); }
    let manifest = summary.open(storage.units(), &storage.options().memory).await?;
    for entry in manifest.entries {
        let source = entry.source.ok_or_else(|| Anomaly::from_code(
            rtdb_catalog::errors::COLD_MANIFEST, "Missing cold lineage source",
        ))?;
        let descriptor = source.file()?;
        if !visit_descriptor(storage, &descriptor, follow, gap, visit).await? { return Ok(false); }
    }
    Ok(true)
}

async fn visit_descriptor<F>(
    storage: &ErasureStorage, descriptor: &rtdb_catalog::proto::publication::File, follow: Names, gap: &mut Option<Anomaly>,
    visit: &mut (impl FnMut(Reached) -> F + Send),
) -> Result<bool>
where F: Future<Output = Result<bool>> + Send,
{
    for object in descriptor.recorded_objects() {
        if !visit(object?).await? { return Ok(false); }
    }
    if follow == Names::Own { return Ok(true); }
    visit_successors(storage, descriptor, gap, visit).await
}

async fn visit_successors<F>(
    storage: &ErasureStorage, descriptor: &rtdb_catalog::proto::publication::File, gap: &mut Option<Anomaly>,
    visit: &mut (impl FnMut(Reached) -> F + Send),
) -> Result<bool>
where F: Future<Output = Result<bool>> + Send,
{
    let successors = super::erasure::successor_objects(storage.store().as_ref(), storage.units(), descriptor).await?;
    for object in follow_past_gap(successors, gap) {
        if !visit(object).await? { return Ok(false); }
    }
    Ok(true)
}

/// Whether `walked` names all that a settlement of `db` owes. What it names can go meanwhile, each object on its own
/// decision, except those that lead to what the walk could not follow. The record stays, because an object that the walk
/// could not name may still be stored.
fn names_all(db: Uuid, walked: &Walked<super::erasure::Replaced, Anomaly>) -> bool {
    match walked {
        Walked::Whole(_) => true,
        Walked::Gapped(_, gap) => {
            tracing::warn!(database = %db, code = %gap.code.name,
                "Keeping a retirement record open because a retired object does not decode, or is gone and nothing records its removal");
            false
        }
    }
}

/// Whether `error` says that an object is stored and does not decode. Reading it again answers the same until its bytes are
/// restored, so a pass sets the object aside and does its other work.
fn is_damaged(error: &Anomaly) -> bool { error.has_detail(public::CORRUPT_OBJECT) }

/// What an operator is told of a disposal of `database` that failed on damaged bytes: the object, or only the code where the
/// error names none. Nothing but restored bytes lets such a disposal go on, so it is never taken as finished, and its due
/// tries again with a growing pause.
fn damage_told(database: Uuid, error: &Anomaly) -> Option<super::erasure::ErasureIncident> {
    let named = error.context.get("key").and_then(|key| key.as_str()).and_then(|key| ObjectKey::new(key).ok());
    match disposal_plan::judge_damage_incident(is_damaged(error), error.code == rtdb_unit_contract::error::MALFORMED_UNIT, named.is_some()) {
        disposal_plan::DamageAction::Ignore => None,
        disposal_plan::DamageAction::ObjectUnsettled => named.map(|object| super::erasure::ErasureIncident::ObjectUnsettled { database, object }),
        disposal_plan::DamageAction::DisposalWaits => Some(super::erasure::ErasureIncident::DisposalWaits {
            database, wait: disposal_evidence::UnreadWait::Unavailable { code: error.code.name.to_string() },
        }),
    }
}

/// How many of the objects that a recovery point misses its refusal names.
const NAMED_MISSING: usize = 16;

/// What a walk of a recovery point could not name, if anything.
fn walk_gap(walked: Result<Walked<bool, Anomaly>>) -> Result<Option<Anomaly>> {
    match walked {
        Ok(Walked::Whole(_)) => Ok(None),
        Ok(Walked::Gapped(_, gap)) => Ok(Some(gap)),
        // What only a page that does not open names stays unknown, so the page stands for it.
        Err(error) if pass_step::leaves_gap(is_damaged(&error), birth_page_went(&error)) => Ok(Some(error)),
        Err(error) => Err(error),
    }
}

/// The objects that a recovery point misses, each with the code that says why.
#[derive(Default)]
struct MissingObjects(BTreeMap<String, &'static str>);

impl MissingObjects {
    /// An object that both the shipment and the walk miss counts once.
    fn add(&mut self, error: &Anomaly) {
        let key = error.context.get("key").and_then(serde_json::Value::as_str).unwrap_or("an object that the walk could not name");
        self.0.entry(key.to_owned()).or_insert(error.code.name);
    }

    /// Whether the point misses none, or how many it misses and the first of them.
    fn none(self, db: Uuid, through: Lsn) -> Result<()> {
        if self.0.is_empty() { return Ok(()); }
        let count = self.0.len();
        let named = self.0.into_iter().take(NAMED_MISSING).map(|(key, code)| (key, code.into())).collect();
        Err(Anomaly::from_code(crate::errors::RECOVERY_POINT_INCOMPLETE,
            format!("The recovery point of {db} at {} misses {count} of its objects, so its root is not shipped", through.0))
            .with_context("missing", count.into())
            .with_context("objects", serde_json::Value::Object(named)))
    }
}

/// The newest root whose recovery point is complete, with its object as the recovery history holds it.
struct LastPoint {
    object: Reached,
    root: RegisteredRoot,
}

/// What the walk named, with the first gap kept for the answer of the whole visit.
fn follow_past_gap(walked: Walked<Vec<Reached>, Anomaly>, first: &mut Option<Anomaly>) -> Vec<Reached> {
    match walked {
        Walked::Whole(objects) => objects,
        Walked::Gapped(objects, gap) => {
            first.get_or_insert(gap);
            objects
        }
    }
}

pub(super) fn db_root(db: Uuid, through: u64, digest: [u8; 32]) -> DbRoot { DbRoot { db, root: root_ref(db, rtdb_storage_encoding::coord::Lsn(through), digest) } }

/// The log position of the raise in force. The archive below it is judged there, and never at the version of the floor.
fn archive_floor_bound(seen: Option<&SeenDatabase>) -> Option<Lsn> {
    seen.and_then(|seen| seen.standing.floor).map(|floor| floor.frame)
}

// A local miss cannot pay an outstanding recovery erase. Only families
// with physical admission have a permanent settlement record.
async fn missing_birth_object_released(store: &UnitStore, key: &ObjectKey) -> Result<bool> {
    Ok(!rtdb_unit_contract::unit_name::KeyFamily::of(key)?.requires_close()
        || store.retirement_state(key).await? == RetirementState::Settled)
}

/// Passive state of one collection pass: the evidence it projects for the `rtdb-reclaim` kernel, which decides every
/// removal ([`rtdb_reclaim::decide_object_removal`]) and every reach ([`rtdb_reclaim::reach`]). The kernel answers
/// [`MissingEvidence`] for anything not yet projected; the pass reads exactly that from storage and asks again, so
/// missing evidence is read or aborts the pass, and never decides. Each judgment retains only memberships for its
/// candidate object. Catalog pages share the pass's bounded page cache.
struct Reachability<'a> {
    reclamation: &'a Reclamation<'a>,
    disposed: bool,
    probes: BranchProbes<'a>,
    evidence: ReachEvidence,
    graph_entries: usize,
    /// How often each member was read again for the object under judgment.
    rereads: BTreeMap<Uuid, usize>,
    stream_only: bool,
    root_set: Dated<RootSet>,
    coverage: Coverage,
    points: FamilyPoints,
}

/// What a walk for a reader of one object found.
enum Reader {
    Found(Uuid),
    /// No reader, by roots and whole lists of births that all hold from this place.
    Absent(ReadSince),
}

/// A database's own protections, read together.
#[derive(Clone)]
struct Family { roots: MemberRoots, coverage: Coverage }

impl<'a> Reachability<'a> {
    async fn of(reclamation: &'a Reclamation<'a>, db: Uuid) -> Result<Self> {
        let (disposed, family) = Self::family(reclamation, db).await?;
        let mut reach = Self {
            reclamation, disposed,
            probes: BranchProbes::new(reclamation.storage), evidence: ReachEvidence::default(), graph_entries: 0,
            rereads: BTreeMap::new(), stream_only: false, coverage: family.coverage, root_set: family.clone().map(|family| family.roots.cut),
            points: FamilyPoints::default(),
        };
        reach.project(db, family.map(|family| family.roots)).await?;
        Ok(reach)
    }

    async fn family(reclamation: &Reclamation<'_>, db: Uuid) -> Result<(bool, Dated<Family>)> {
        let storage = reclamation.storage;
        let store = storage.store().as_ref();
        let disposed = CollectionRecords::new(store).is_disposed(db).await?;
        let family = Dated::read(async {
            let roots = current_roots_unbounded(store, db, disposed).await?;
            let coverage = disposing_coverage(store, storage.domain_name(), reclamation.time.as_ref(), db).await?;
            Ok::<_, Anomaly>(Family { roots, coverage })
        }).await?;
        Ok((disposed, family))
    }

    /// Reads `db`'s protections again: whether it is disposed, its current roots, its birth references and its
    /// generation coverage ([`coverage::disposing`]). Every other member is read again on demand.
    /// If `db`'s immediate birth fan-out exceeds [`REACH_ENTRIES`], switches this pass to paginated streaming closure
    /// ([`Self::stream_reach`]) rather than failing or truncating.
    async fn refresh(&mut self, db: Uuid) -> Result<()> {
        let (disposed, family) = Self::family(self.reclamation, db).await?;
        self.disposed = disposed;
        self.coverage = family.coverage;
        self.root_set = family.clone().map(|family| family.roots.cut);
        self.project(db, family.map(|family| family.roots)).await
    }

    async fn project(&mut self, db: Uuid, roots: Dated<MemberRoots>) -> Result<()> {
        self.reset_graph();
        match self.project_member(db, self.disposed, roots).await {
            Ok(()) => Ok(()),
            Err(error) if error.is_memory_exhausted() => {
                self.reset_graph();
                self.stream_only = true;
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    fn reset_graph(&mut self) {
        self.graph_entries = 0;
        self.stream_only = false;
        self.evidence.disposed.clear();
        self.evidence.member_roots.clear();
        self.evidence.fork_pins.clear();
        self.evidence.unborn.clear();
        self.evidence.ended.clear();
        self.evidence.incoming_birth.clear();
        self.evidence.outgoing_births.clear();
        self.evidence.births_without_catalog.clear();
        self.clear_memberships();
    }

    fn clear_memberships(&mut self) {
        self.rereads.clear();
        self.evidence.root_objects.clear();
        self.evidence.birth_historical_objects.clear();
    }

    /// Projects a member's birth references, disposal state and current roots.
    /// The member's roots mark it projected for the kernel.
    async fn project_member(&mut self, member: Uuid, disposed: bool, roots: Dated<MemberRoots>) -> Result<()> {
        let store = self.reclamation.storage.store().as_ref();
        refuse_owner_references(store, member).await?;
        let incoming = self.probes.incoming(member).await?;
        let outgoing = lineage::live_birth_catalogs(store, member).await?;
        self.probes.tell_lost(member, &outgoing);
        // Each inspected root or birth may add one membership to each of the candidate's two probes.
        let entries = disposal_plan::graph_member_entries(roots.cut.live.len(), incoming.is_some(), outgoing.len())
            .ok_or_else(reach_limit)?;
        self.graph_entries = admit_reach_entries(self.graph_entries, entries)?;
        if let Some((owner, root)) = incoming {
            self.evidence.incoming_birth.insert(member, BirthReference { database: owner, root });
        }
        self.evidence.births_without_catalog.insert(member, outgoing.iter()
            .filter(|birth| birth.catalog.is_none()).map(|birth| birth.child).collect());
        self.evidence.outgoing_births.insert(member, outgoing.map(|births| births.into_iter()
            .filter_map(|birth| Some(BirthReference { database: birth.child, root: catalog_root(birth.catalog?) })).collect()));
        self.record_member_roots(member, disposed, roots);
        Ok(())
    }

    fn record_member_roots(&mut self, member: Uuid, disposed: bool, roots: Dated<MemberRoots>) {
        if disposed {
            self.evidence.disposed.insert(member);
        }
        if roots.unborn { self.evidence.unborn.insert(member); } else { self.evidence.unborn.remove(&member); }
        if roots.ended { self.evidence.ended.insert(member); } else { self.evidence.ended.remove(&member); }
        self.probes.decides_over(member, disposed, &roots);
        self.evidence.fork_pins.insert(member, roots.fork_pins.clone());
        self.evidence.member_roots.insert(member, roots.map(|roots| roots.cut.live));
    }

    /// Reads the one piece of evidence the kernel found missing. A member that changes each time it is read is refused in the
    /// end, and the paged walk judges the object, which has a bound of its own ([`rtdb_reclaim::Readings::next_round`]).
    async fn supply(&mut self, missing: MissingEvidence, key: &ObjectKey) -> Result<()> {
        match missing {
            MissingEvidence::MemberRoots(member) => return self.supply_roots(member).await,
            MissingEvidence::RootObjects(root) => {
                let reached = self.probes.catalog_contains(root, key).await?;
                self.evidence.root_objects.insert(root, reached.then(|| key.clone()).into_iter().collect());
            }
            MissingEvidence::BirthHistoricalObjects(root) => return self.supply_birth(root, key).await,
        }
        Ok(())
    }

    async fn supply_birth(&mut self, root: CatalogRoot, key: &ObjectKey) -> Result<()> {
        let reached = self.probes.birth_names(root, key).await?;
        self.evidence.birth_historical_objects.insert(root, reached.map(|named| named.then(|| key.clone()).into_iter().collect()));
        Ok(())
    }

    async fn supply_roots(&mut self, member: Uuid) -> Result<()> {
        let store = self.reclamation.storage.store().as_ref();
        if self.evidence.member_roots.contains_key(&member) {
            let rereads = self.rereads.entry(member).or_default();
            *rereads = collection_w50_step::next_reread(*rereads, rtdb_reclaim::MAX_ROUNDS).ok_or_else(reach_limit)?;
        }
        let disposed = CollectionRecords::new(store).is_disposed(member).await?;
        let roots = Dated::read(current_roots(store, member, disposed)).await?;
        self.project_member(member, disposed, roots).await
    }

    async fn extend_graph(&mut self, missing: MissingEvidence, key: &ObjectKey) -> Result<()> {
        match self.supply(missing, key).await {
            Ok(()) => Ok(()),
            Err(error) if error.is_memory_exhausted() => {
                self.reset_graph();
                self.stream_only = true;
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    /// The paged walk of a lineage whose fan-out or depth exceeds the in-memory [`ReachEvidence`] workspace
    /// ([`REACH_ENTRIES`]): [`reach::reader_of`].
    async fn stream_reach(&self, start: Uuid, key: &ObjectKey, readers: ReachReaders) -> Result<Dated<Option<Uuid>>> {
        Dated::read(reach::reader_of(&mut PagedReads { probes: &self.probes, object: key, readers }, start, key)).await
    }

    async fn decide_streaming(
        &self, db: Uuid, key: &ObjectKey, retirement_at: Option<u64>, claims: &Listing<Claims>, ended: bool,
        readers: ReachReaders,
    ) -> Result<RemovalDecision> {
        let coverage_known = self.coverage == Coverage::Known;
        let unsettled = retirement_at.is_some_and(|at| self.root_set.holds_before(db, at));
        let reached = if disposal_plan::should_stream_reach(coverage_known, unsettled) {
            Some(self.stream_reach(db, key, readers).await?)
        } else {
            None
        };
        Ok(decide_object_removal_from_reach(
            db, key, self.coverage, retirement_at, &self.root_set, reached.as_ref(), claims, ended,
        ))
    }

    /// The kernel's removal decision for `key` of `db` over this pass's evidence and coverage.
    async fn decide(
        &mut self, db: Uuid, key: &ObjectKey, retirement_at: Option<u64>, claims: &Listing<Claims>, ended: bool,
        readers: ReachReaders,
    ) -> Result<RemovalDecision> {
        if !self.stream_only { self.clear_memberships(); }
        while !self.stream_only {
            match rtdb_reclaim::decide_object_removal(
                db, key, self.coverage, retirement_at, &self.root_set, &self.evidence, claims, ended, readers,
            ) {
                Ok(decision) => return Ok(decision),
                Err(missing) => self.extend_graph(missing, key).await?,
            }
        }
        self.decide_streaming(db, key, retirement_at, claims, ended, readers).await
    }

    /// The first member of `db`'s sharing lineage that reaches `key`, by the kernel's reach.
    async fn reader(&mut self, db: Uuid, key: &ObjectKey, readers: ReachReaders) -> Result<Option<Uuid>> {
        Ok(match self.find_reader(db, key, readers).await? {
            Reader::Found(reader) => Some(reader),
            Reader::Absent(_) => None,
        })
    }

    /// [`Self::reader`] as a deletion takes it: the absence of a reader carries the place from which it holds.
    async fn find_reader(&mut self, db: Uuid, key: &ObjectKey, readers: ReachReaders) -> Result<Reader> {
        if !self.stream_only { self.clear_memberships(); }
        while !self.stream_only {
            match rtdb_reclaim::reach(&self.evidence, db, key, readers) {
                Ok(found) => return self.graph_reader(found),
                Err(missing) => self.extend_graph(missing, key).await?,
            }
        }
        Ok(streamed(&self.stream_reach(db, key, readers).await?))
    }

    fn graph_reader(&self, found: Option<Uuid>) -> Result<Reader> {
        match found {
            Some(reader) => Ok(Reader::Found(reader)),
            None => Ok(Reader::Absent(self.evidence.since().ok_or_else(reach_limit)?)),
        }
    }

    /// A member that reads `key`, which an erase job of `issuer` uploaded. The job patches files its descendants wrote
    /// after their births, which no birth catalog names, so a walk from the issuer alone does not arrive at them.
    /// Each seed is evaluated within its own bounded graph so independent forks do not exhaust the 16,384-entry
    /// cap by summing across unrelated walks.
    async fn erase_reader(&mut self, issuer: Uuid, key: &ObjectKey) -> Result<Reader> {
        let scope = Dated::read(super::erasure::erase_scope(self.reclamation.storage, issuer)).await?;
        self.scope_reader(scope, key).await
    }

    async fn scope_reader(&mut self, scope: Dated<Vec<Uuid>>, key: &ObjectKey) -> Result<Reader> {
        let mut first_error = None;
        let mut since = scope.since();
        for member in scope.into_value() {
            self.reset_graph();
            let reading = self.find_reader(member, key, ReachReaders::Any).await;
            if let Some(reader) = Self::record_reading(reading, &mut since, &mut first_error) {
                return Ok(Reader::Found(reader));
            }
        }
        first_error.map_or(Ok(Reader::Absent(since)), Err)
    }

    fn record_reading(reading: Result<Reader>, since: &mut ReadSince, first_error: &mut Option<Anomaly>) -> Option<Uuid> {
        match reading {
            Ok(Reader::Found(reader)) => return Some(reader),
            Ok(Reader::Absent(read)) => *since = since.earliest(read),
            Err(error) => { first_error.get_or_insert(error); }
        }
        None
    }

    /// Whether `owner`, whose catalog a leaf was born with, answers for every object in `kept`: one of its current roots
    /// names the object, or one of its open retirement records owes the removal. The birth catalog cannot tell, because its
    /// pages go before the leaf does.
    ///
    /// A record is written before the root that drops its objects is published, so the roots are read first: an object that
    /// leaves them meanwhile is in a record. A no lets the leaf wait. It waits no longer than another member reads the
    /// object, because the leaf removes what nobody reads itself.
    async fn answered_by_owner(&self, owner: Uuid, kept: &[ObjectKey]) -> Result<bool> {
        let wanted: BTreeSet<&ObjectKey> = kept.iter().collect();
        let mut answered = BTreeSet::new();
        self.answer_from_roots(owner, &wanted, &mut answered).await?;
        if collection_step::still_seeks(answered.len(), wanted.len()) {
            self.answer_from_records(owner, &wanted, &mut answered).await?;
        }
        Ok(rtdb_reclaim::kept_answered_by_owner(&answered, kept))
    }

    async fn answer_from_roots(
        &self, owner: Uuid, wanted: &BTreeSet<&ObjectKey>, answered: &mut BTreeSet<ObjectKey>,
    ) -> Result<()> {
        let storage = self.reclamation.storage;
        let store = storage.store().as_ref();
        let collection = CollectionRecords::new(store);
        let disposed = collection.is_disposed(owner).await?;
        for root in current_roots_unbounded(store, owner, disposed).await?.cut.live {
            if !collection_step::still_seeks(answered.len(), wanted.len()) { break; }
            self.probes.walk(root, false, |key| {
                if wanted.contains(&key) { answered.insert(key); }
                collection_step::still_seeks(answered.len(), wanted.len())
            }).await?;
        }
        Ok(())
    }

    async fn answer_from_records(
        &self, owner: Uuid, wanted: &BTreeSet<&ObjectKey>, answered: &mut BTreeSet<ObjectKey>,
    ) -> Result<()> {
        let storage = self.reclamation.storage;
        let store = storage.store().as_ref();
        let collection = CollectionRecords::new(store);
        let records = collection.retirements(owner).await?;
        let (mut owed, captured) = Self::retirement_evidence(records);
        let seals = |key: &ObjectKey| captured.get(key).copied();
        if let Some(record) = collection.final_retirement(owner).await? {
            owed.extend(record.retired.into_iter().map(RetiredObject::into_key));
        }
        let claims = collection.claims(owner).await?;
        let mut walked = super::erasure::retirement_successors(store, storage.units(), owed, &claims, &seals).await?;
        // An object behind a gap stays unanswered.
        answered.extend(walked.seen_mut().objects.drain(..).filter(|key| wanted.contains(key)));
        Ok(())
    }

    /// Keep every starting occurrence, including names shared across records.
    /// The last seal in record order answers a missing header.
    fn retirement_evidence(records: Vec<(ObjectKey, Retirement)>) -> (Vec<ObjectKey>, BTreeMap<ObjectKey, UnitSeal>) {
        let mut owed = Vec::with_capacity(records.iter().map(|(_, record)| record.retired.len()).sum());
        let mut seals = BTreeMap::new();
        for (_, record) in records {
            let (names, captured) = record.into_retired_parts();
            owed.extend(names);
            seals.extend(captured);
        }
        (owed, seals)
    }
}

fn streamed(walk: &Dated<Option<Uuid>>) -> Reader {
    match **walk {
        Some(reader) => Reader::Found(reader),
        None => Reader::Absent(walk.since()),
    }
}

/// Passive visitor over the catalog snapshots of reverse references.
pub(crate) struct BranchProbes<'a> {
    storage: &'a ErasureStorage,
    cache: Arc<PageCache>,
    /// The newest published root of each member, by the last reading that a decision of this pass rests on. A member that
    /// ended has none.
    newest: std::sync::Mutex<BTreeMap<Uuid, Option<RegisteredRoot>>>,
    names: std::sync::Mutex<RootNames>,
    /// The lost records that these probes told an operator of.
    told: std::sync::Mutex<BTreeSet<(Uuid, lineage::LostRecord)>>,
}

fn catalog_root(root: rtdb_lineage::NamedRoot) -> CatalogRoot { (root.owner, root.at, root.digest) }

impl<'a> BranchProbes<'a> {
    pub(crate) fn new(storage: &'a ErasureStorage) -> Self {
        Self {
            storage,
            cache: crate::storage::page_cache(storage.options()),
            newest: std::sync::Mutex::default(),
            names: std::sync::Mutex::default(),
            told: std::sync::Mutex::default(),
        }
    }

    /// Tells an operator of each record that `births` of `parent` lack. A walk goes on without it.
    fn tell_lost(&self, parent: Uuid, births: &[lineage::LiveBirth]) {
        for birth in births {
            if let Some(record) = birth.lost { self.tell_lost_record(birth.child, Some(parent), record); }
        }
    }

    fn tell_lost_record(&self, child: Uuid, owner: Option<Uuid>, record: lineage::LostRecord) {
        if self.told.lock().unwrap_or_else(PoisonError::into_inner).insert((child, record)) {
            super::erasure::ErasureIncident::BirthRecordLost { database: child, owner, record }.raise(self.storage.incidents());
        }
    }

    /// Notes the roots of `member` that a decision reads.
    fn decides_over(&self, member: Uuid, disposed: bool, roots: &MemberRoots) {
        let newest = if disposed { None } else { roots.cut.published.last().copied() };
        self.newest.lock().unwrap_or_else(PoisonError::into_inner).insert(member, newest);
    }

    async fn pages(&self, root: CatalogRoot) -> Result<impl futures::Stream<Item = Result<ObjectKey>> + Send + 'static> {
        let storage = self.storage;
        Ok(reachable_index_pages(root_ref(root.0, rtdb_storage_encoding::coord::Lsn(root.1), root.2), storage.store().clone(),
            storage.object_names(root.0).await?, Arc::clone(&self.cache), storage.head_codec()))
    }

    /// Whether the current `root` names `target`. A root whose walk met a gap refuses.
    async fn catalog_contains(&self, root: CatalogRoot, target: &ObjectKey) -> Result<bool> {
        self.catalog_names(root, false, target).await?.whole().map_err(|()| Anomaly::from_code(
            rtdb_gc::errors::UNCERTIFIED_COVERAGE, "The walk of a current root met an object that it cannot follow"))
    }

    /// Whether the birth catalog `root` names `target`. It outlives its own pages and the originals it names, so a gap is no
    /// fault.
    async fn birth_names(&self, root: CatalogRoot, target: &ObjectKey) -> Result<Walked<bool>> {
        self.catalog_names(root, true, target).await
    }

    async fn catalog_names(&self, root: CatalogRoot, historical: bool, target: &ObjectKey) -> Result<Walked<bool>> {
        let remembered = self.names.lock().unwrap_or_else(PoisonError::into_inner).recall(&(root, historical), target);
        match remembered {
            Some(Remembered::Names(named)) => return Ok(named),
            Some(Remembered::TooLarge) => return self.catalog_matches(root, historical, |object| object == target).await,
            None => {}
        }
        self.index_catalog_names(root, historical, target).await
    }

    async fn index_catalog_names(&self, root: CatalogRoot, historical: bool, target: &ObjectKey) -> Result<Walked<bool>> {
        let mut collected: Option<BTreeSet<ObjectKey>> = Some(BTreeSet::new());
        let mut found = false;
        let walked = self.walk(root, historical, |key| {
            found = pass_step::finds(found, key == *target);
            if let Some(set) = collected.as_mut() {
                set.insert(key);
                if ring_step::catalog_name_budget_exceeded(set.len(), root_names::MAX_NAMES_OF_ROOT) {
                    collected = None;
                }
            }
            collection_step::walks_on(collected.is_some(), found)
        }).await?;
        self.names.lock().unwrap_or_else(PoisonError::into_inner).keep((root, historical), walked.clone().map(|_| collected));
        Ok(walked.map(|_| found))
    }

    async fn catalog_matches(&self, root: CatalogRoot, historical: bool, matches: impl Fn(&ObjectKey) -> bool + Send + Sync) -> Result<Walked<bool>> {
        let mut found = false;
        let walked = self.walk(root, historical, |key| {
            found = matches(&key);
            !found
        }).await?;
        Ok(walked.map(|_| found))
    }

    /// Visits what `root` names while `visit` asks for more. A gap in a current root refuses with its own error, and one
    /// in a birth catalog is part of the answer.
    async fn walk(
        &self, (owner, through, digest): CatalogRoot, historical: bool, mut visit: impl FnMut(ObjectKey) -> bool + Send,
    ) -> Result<Walked<bool>> {
        let follow = if historical { Names::Birth } else { Names::Current };
        let walked = visit_catalog_objects(self.storage, &[db_root(owner, through, digest)], follow, &self.cache, |object| {
            ready(Ok(visit(object.key)))
        }).await?;
        if historical { return Ok(walked.without_cause()); }
        walked.whole().map(Walked::Whole)
    }

}

impl BirthEdges for BranchProbes<'_> {
    async fn incoming(&self, child: Uuid) -> Result<Option<(Uuid, CatalogRoot)>> {
        let incoming = lineage::incoming_birth(self.storage.store().as_ref(), child).await.inspect_err(|error| {
            if error.code == rtdb_unit_contract::errors::LINEAGE_REGISTER_LOST {
                self.tell_lost_record(child, None, lineage::LostRecord::Register);
            }
        })?;
        Ok(incoming.map(|birth| {
            if birth.lost { self.tell_lost_record(child, Some(birth.catalog.owner), lineage::LostRecord::Reference); }
            (birth.catalog.owner, catalog_root(birth.catalog))
        }))
    }

    async fn outgoing_page(&self, parent: Uuid, walk: &mut lineage::BirthWalk) -> Result<Option<Vec<(Uuid, Option<CatalogRoot>)>>> {
        let Some(births) = lineage::live_birth_catalogs_page(self.storage.store().as_ref(), parent, walk).await? else { return Ok(None) };
        self.tell_lost(parent, &births);
        Ok(Some(births.into_iter().map(|birth| (birth.child, birth.catalog.map(catalog_root))).collect()))
    }

    async fn shares(&mut self, root: CatalogRoot, wanted: &BTreeSet<ObjectKey>) -> Result<bool> {
        Ok(self.catalog_matches(root, true, |object| wanted.contains(object)).await?.may_hold())
    }
}

/// Passive: what the paged walk for a reader of `object` reads of the store.
struct PagedReads<'a, 'b> {
    probes: &'b BranchProbes<'a>,
    object: &'b ObjectKey,
    readers: ReachReaders,
}

impl BirthEdges for PagedReads<'_, '_> {
    async fn incoming(&self, child: Uuid) -> Result<Option<(Uuid, CatalogRoot)>> { self.probes.incoming(child).await }

    async fn outgoing_page(&self, parent: Uuid, walk: &mut lineage::BirthWalk) -> Result<Option<Vec<(Uuid, Option<CatalogRoot>)>>> {
        self.probes.outgoing_page(parent, walk).await
    }

    /// The walk wants its one object, and the probes keep the names of a catalog for the next one.
    async fn shares(&mut self, root: CatalogRoot, _: &BTreeSet<ObjectKey>) -> Result<bool> {
        Ok(self.probes.birth_names(root, self.object).await?.may_hold())
    }
}

fn counted_roots(counted: Counted, roots: &MemberRoots) -> Option<&BTreeSet<CatalogRoot>> {
    match counted {
        Counted::ForkPins => Some(&roots.fork_pins),
        Counted::Nothing => None,
        Counted::All => Some(&roots.cut.live),
    }
}

impl ReaderReads for PagedReads<'_, '_> {
    async fn roots(&self, database: Uuid) -> Result<(Word, bool)> {
        let store = self.probes.storage.store().as_ref();
        refuse_owner_references(store, database).await?;
        let disposed = CollectionRecords::new(store).is_disposed(database).await?;
        let roots = current_roots_unbounded(store, database, disposed).await?;
        self.probes.decides_over(database, disposed, &roots);
        let word = roots.word();
        let counted = counted_roots(self.readers.counted(database, disposed), &roots);
        for &root in counted.into_iter().flatten() {
            if self.probes.catalog_contains(root, self.object).await? { return Ok((word, true)); }
        }
        Ok((word, false))
    }
}

/// The roots of [`Reclamation::withdrawn_roots`] and those of them whose catalog could not be read in this pass.
struct WithdrawnRoots {
    roots: BTreeSet<CatalogRoot>,
    unreadable: BTreeSet<CatalogRoot>,
    /// The place from which the claims and the root objects that name them were read.
    since: ReadSince,
}

impl WithdrawnRoots {
    /// Whether `key` must wait for the object of one of these roots. A root whose catalog cannot be read could name any
    /// file, so every file waits for it. The wait ends with the upload claim of its object: the collector takes the
    /// object by its name and needs no catalog for it. An object that arrives after that goes at the start of the next pass.
    async fn hold(&mut self, probes: &BranchProbes<'_>, key: &ObjectKey) -> bool {
        for &root in &self.roots {
            if self.unreadable.contains(&root) { return true; }
            if Self::root_holds(probes, root, key, &mut self.unreadable).await { return true; }
        }
        false
    }

    async fn root_holds(
        probes: &BranchProbes<'_>, root: CatalogRoot, key: &ObjectKey, unreadable: &mut BTreeSet<CatalogRoot>,
    ) -> bool {
        match probes.catalog_contains(root, key).await {
            Ok(named) => named,
            Err(error) => {
                tracing::warn!(database = %root.0, position = root.1, code = error.code.name,
                    "Keeping files because the catalog of a released root cannot be read");
                unreadable.insert(root);
                true
            }
        }
    }
}

/// How many names one reading of a family serves at most. Each of them is probed before it, and a probe is one request.
const PROBED_TOGETHER: usize = 1024;

/// One retirement to settle.
struct Retiring<'r> {
    /// `None` for a final retirement, which keeps no seals.
    settlement: Option<RetirementSettlement<'r>>,
    /// The recorded objects and their sealed successors, a replacement before its original. An object that the record also
    /// adds is under the custody of the publication that took it, so it is not here.
    objects: Vec<ObjectKey>,
    seals: Vec<(ObjectKey, UnitSeal)>,
    links: Vec<(ObjectKey, ObjectKey)>,
    unfollowed: Vec<ObjectKey>,
    /// Whether the walk named everything.
    whole: bool,
}

impl<'r> Retiring<'r> {
    fn of(
        db: Uuid, record_database: Uuid, settlement: Option<RetirementSettlement<'r>>, recorded: &BTreeSet<RetiredObject>,
        seals: Vec<(ObjectKey, UnitSeal)>, mut walked: Walked<super::erasure::Replaced, Anomaly>, added: &BTreeSet<&ObjectKey>,
    ) -> Result<Self> {
        if record_database != db {
            return Err(Anomaly::from_code(
                crate::errors::COLLECTION_DATABASE,
                format!("Retirement record belongs to database {record_database}, not {db}"),
            ));
        }
        let recorded = Self::take_recorded(recorded, &mut walked.seen_mut().objects)?;
        let mut objects = Self::ordered_candidates(recorded, &seals, &walked.seen().links);
        Self::validate_retired_owners(db, &objects)?;
        objects.retain(|key| !added.contains(key));
        let whole = names_all(db, &walked);
        let super::erasure::Replaced { links, unfollowed, .. } = std::mem::take(walked.seen_mut());
        Ok(Self { settlement, objects, seals, links, unfollowed, whole })
    }

    /// Only the starting keys are recorded.
    /// The order of the successors comes from their captured seals and links, even after a retry.
    fn take_recorded(recorded: &BTreeSet<RetiredObject>, walked: &mut Vec<ObjectKey>) -> Result<Vec<ObjectKey>> {
        let mut keys = std::mem::take(walked);
        keys.truncate(recorded.len());
        if !keys.iter().eq(recorded.iter().map(RetiredObject::key)) {
            return Err(Anomaly::from_code(rtdb_gc::errors::UNCERTIFIED_COVERAGE, "The walk did not start at the recorded objects"));
        }
        Ok(keys)
    }

    /// With no edges, the postorder is the input order if each name occurs once and no sealed successor precedes it.
    /// A retry can still owe a successor through a captured seal alone.
    fn ordered_candidates(
        recorded: Vec<ObjectKey>, seals: &[(ObjectKey, UnitSeal)], links: &[(ObjectKey, ObjectKey)],
    ) -> Vec<ObjectKey> {
        if links.is_empty() {
            let names = WalkNames::of(&recorded);
            if names.all_distinct() && seals.iter().all(|(key, _)| names.contains(key)) {
                return recorded;
            }
        }
        retirement_seals::settlement_order(recorded, seals, links)
    }

    fn validate_retired_owners(db: Uuid, objects: &[ObjectKey]) -> Result<()> {
        for key in objects {
            let owner = rtdb_unit_contract::unit_name::exclusive_database(key);
            if !collection_w50_step::owner_admitted(owner.map(|owner| owner == db)) {
                return Err(Anomaly::from_code(
                    crate::errors::COLLECTION_DATABASE,
                    format!("Retired object {} belongs to another database, not {db}", key.as_str()),
                ));
            }
        }
        Ok(())
    }
}

type DecidedProbe = (ObjectKey, RetirementProbe, rtdb_reclaim::Unneeded);

enum ProbeDecision {
    Remove(rtdb_reclaim::Unneeded),
    Wait,
    Transferred { keeps_record: bool },
    Stop,
}

type OrphanProbe<'a> = (&'a ObjectKey, &'a [Claim], RetirementProbe);

struct OrphanPass<'a> {
    batch: RetirementBatch<'a>,
    deleted: Vec<ObjectKey>,
    pending: usize,
    first_error: Option<Anomaly>,
    withdrawn: Option<WithdrawnRoots>,
}

/// The ordinary settlement already has one seal per name in key order.
/// A final retirement can supply headers in walk order, with the last observation of a name taking precedence.
enum SealIndex<'a> {
    Ordered(&'a [(ObjectKey, UnitSeal)]),
    ByName(Vec<&'a (ObjectKey, UnitSeal)>),
}

impl<'a> SealIndex<'a> {
    fn of(seals: &'a [(ObjectKey, UnitSeal)]) -> Self {
        if seals.is_sorted_by(|a, b| a.0 < b.0) {
            Self::Ordered(seals)
        } else {
            let mut by_name: Vec<_> = seals.iter().collect();
            by_name.sort_by(|a, b| a.0.cmp(&b.0));
            Self::ByName(by_name)
        }
    }

    fn get(&self, key: &ObjectKey) -> Option<&UnitSeal> {
        let (name, seal) = match self {
            Self::Ordered(seals) => seals.get(seals.partition_point(|entry| &entry.0 < key))?,
            Self::ByName(seals) => {
                let end = seals.partition_point(|entry| &entry.0 <= key);
                *seals.get(end.checked_sub(1)?)?
            }
        };
        (name == key).then_some(seal)
    }

    fn contains_key(&self, key: &ObjectKey) -> bool { self.get(key).is_some() }
}

struct ProbeWork<'a, 'claims> {
    claims: &'claims BTreeMap<ObjectKey, Vec<Claim>>,
    seals_by_key: &'a SealIndex<'a>,
    batch: &'a mut RetirementBatch<'claims>,
    deleted: &'a mut BTreeSet<ObjectKey>,
    lease_scope: LeaseScope,
}

/// A [`Retiring`] whose names are probed.
struct Settling<'a, 'r> {
    settlement: Option<RetirementSettlement<'r>>,
    originals: retirement_seals::Originals<'a>,
    seals: &'a [(ObjectKey, UnitSeal)],
    probed: Vec<(ObjectKey, RetirementProbe)>,
    /// Whether something of the record stays.
    left: bool,
}

/// What a certified disposal read of a leaf before it asked the owner of the leaf's birth catalog.
struct DisposedLeaf {
    incoming: Option<(Uuid, RegisteredRoot)>,
    records: Vec<(ObjectKey, Retirement)>,
    terminal: Option<FinalRetirement>,
}

/// What was read once after every probe of a [`Reclamation::settle_retired_objects`].
struct AfterProbes {
    claims: Listing<BTreeMap<ObjectKey, Vec<Claim>>>,
    withdrawn: WithdrawnRoots,
}

fn admit_entries(held: usize, additional: usize, limit: usize) -> Result<usize> {
    ring_step::admit_entry_budget(held, additional, limit).ok_or_else(reach_limit)
}

fn admit_reach_entries(held: usize, additional: usize) -> Result<usize> {
    admit_entries(held, additional, REACH_ENTRIES)
}

/// The database's own current roots, including registered roots and open edges.
async fn refuse_owner_references(store: &UnitStore, owner: Uuid) -> Result<()> {
    if lineage::has_owner_references(store, owner).await? {
        return Err(Anomaly::from_code(crate::errors::OWNER_REFERENCE, "The database has a retired owner reference"));
    }
    Ok(())
}

#[derive(Clone)]
pub(super) struct MemberRoots {
    pub(super) cut: RootSet,
    /// The roots of `cut` that the register protects and has not published, from the same reading. A pin of a superseded
    /// root is none of them.
    pub(super) pending: BTreeSet<RegisteredRoot>,
    fork_pins: BTreeSet<CatalogRoot>,
    pub(super) birth: Option<CatalogRoot>,
    /// No root object was found, and the member has not ended.
    unborn: bool,
    /// The member has ended, and nothing of its own keeps the catalog that it was born on.
    ended: bool,
}

impl MemberRoots {
    fn word(&self) -> Word {
        if self.unborn { Word::Rootless } else if self.ended { Word::Ended } else { Word::Rooted }
    }
}

pub(super) async fn current_roots(store: &UnitStore, member: Uuid, disposed: bool) -> Result<MemberRoots> {
    current_roots_with_limit(store, member, disposed, REACH_ENTRIES).await
}

pub(super) async fn current_roots_unbounded(store: &UnitStore, member: Uuid, disposed: bool) -> Result<MemberRoots> {
    current_roots_with_limit(store, member, disposed, MAX_CLOSURE_MEMBERS).await
}

/// Project a single Fold checkpoint. Physical holds participate in reach, but only
/// covered observations discharge tail custody or establish a successor's own root.
fn retained_cut(member: Uuid, checkpoint: Option<&RootRegister>) -> RootSet {
    let Some(checkpoint) = checkpoint else { return RootSet::default() };
    let published: BTreeSet<_> = checkpoint.root_published().collect();
    RootSet {
        registered_epoch: checkpoint.epoch,
        published,
        live: checkpoint.protected().map(|&(at, digest)| (member, at, digest)).collect(),
    }
}

pub(super) async fn read_cut(store: &UnitStore, member: Uuid) -> Result<RootSet> {
    let checkpoint = CollectionRecords::new(store).read_root_register(member).await?;
    Ok(retained_cut(member, checkpoint.as_ref()))
}

/// The roots that the register of `member` protects and has not published. A pin of a superseded root is none of them.
pub(super) async fn pending_roots(store: &UnitStore, member: Uuid) -> Result<BTreeSet<RegisteredRoot>> {
    let register = CollectionRecords::new(store).read_root_register(member).await?;
    Ok(register.map(|register| register.pending().iter().copied().collect()).unwrap_or_default())
}

/// Reconcile the object directory with permanent admission names, including
/// losing copies. Only a registered image can supply recovery evidence.
/// A seal binds the original bytes, including outstanding erases, even
/// when two catalogs are identical.
struct RootInventory {
    objects: Vec<(ObjectKey, durable_roots::ColdRoot)>,
    /// The one of `objects` that holds the target's registered image.
    selected: Option<(ObjectKey, durable_roots::RootRef)>,
    /// The names without a usable object: absent, of a released root, or closed with their deletion still owed.
    missing: Vec<ObjectKey>,
    /// The objects that do not open, of birth roots and of roots the register still supplies. Nothing is known of what one
    /// held. Its name says which root it is, and that decides alone when it goes ([`rtdb_reclaim::superseded_damaged`]).
    damaged: Vec<(ObjectKey, Anomaly)>,
}

impl RootInventory {
    fn selected(&self) -> Option<(&ObjectKey, &durable_roots::RootRef)> {
        self.selected.as_ref().map(|(key, root)| (key, root))
    }

    /// The damaged object of `root`, where no whole copy of it was selected.
    fn unopened(&self, member: Uuid, root: Option<RegisteredRoot>) -> Option<&(ObjectKey, Anomaly)> {
        if self.selected.is_some() { return None; }
        self.damaged.iter().find(|(key, _)| collection_w32_step::is_object_of(root.is_some(), durable_roots::root_key_identity(member, key) == root))
    }

    async fn read(store: &UnitStore, member: Uuid, register: &RootRegister) -> Result<Self> {
        Self::at(store, member, register, register.root_published().max()).await
    }

    async fn at(
        store: &UnitStore, member: Uuid, register: &RootRegister, target: Option<RegisteredRoot>,
    ) -> Result<Self> {
        let directory = durable_roots::roots_prefix_key(member)?;
        let admitted = store.unsettled_admissions(&directory).await?;
        for key in &admitted {
            durable_roots::require_root_key(member, key)?;
        }
        let listed = durable_roots::root_keys(store, member).await?.into_iter().collect();
        Self::reconcile(store, member, register, target, admitted, listed).await
    }

    async fn reconcile(
        store: &UnitStore, member: Uuid, register: &RootRegister, target: Option<RegisteredRoot>,
        admitted: Vec<ObjectKey>, listed: BTreeSet<ObjectKey>,
    ) -> Result<Self> {
        let mut inventory = Self { objects: Vec::new(), selected: None, missing: Vec::new(), damaged: Vec::new() };
        let admitted: BTreeSet<_> = admitted.into_iter().collect();
        // A duplicated name could be both the adjacent fallback and an earlier
        // deletion candidate. Reconcile once per key before ranking by position.
        for key in listed.union(&admitted).cloned() {
            let Some(bytes) = inventory.read_candidate(store, &key, &listed).await? else { continue };
            inventory.open_candidate(member, register, target, key, &bytes)?;
        }
        Ok(inventory)
    }

    fn open_candidate(
        &mut self, member: Uuid, register: &RootRegister, target: Option<RegisteredRoot>, key: ObjectKey, bytes: &[u8],
    ) -> Result<()> {
        let opened = durable_roots::RootObject::stored(member, &key, bytes).and_then(|image| Ok((image.decode()?, image)));
        match opened {
            Ok((decoded, image)) => self.include(register, target, key, decoded, image),
            Err(error) => {
                let supplied = durable_roots::root_key_identity(member, &key).map(|root| register.supplies(root));
                if collection_w50_step::released_damage(supplied) {
                    tracing::warn!(database = %member, object = %key, code = error.code.name,
                        "Passing over a damaged object of a released root");
                    self.missing.push(key);
                } else {
                    tracing::warn!(database = %member, object = %key, code = error.code.name,
                        "A root object does not open. It proves nothing and is kept until a later root replaces it");
                    self.damaged.push((key, error));
                }
                Ok(())
            }
        }
    }

    async fn read_candidate(
        &mut self, store: &UnitStore, key: &ObjectKey, listed: &BTreeSet<ObjectKey>,
    ) -> Result<Option<bytes::Bytes>> {
        match durable_roots::read_open_root(store, key, ObjectRead::Fresh).await {
            Ok(Some(bytes)) => Ok(Some(bytes)),
            // A closed name takes no part in ranking. Its retirement may still need resuming.
            Ok(None) => {
                self.record_closed(key, store.retirement_state(key).await?);
                Ok(None)
            }
            Err(error @ StorageError::MissingObject(_)) => {
                let state = store.retirement_state(key).await?;
                self.record_miss(key, state, listed.contains(key), error)?;
                Ok(None)
            }
            Err(error) => Err(error.into()),
        }
    }

    fn record_closed(&mut self, key: &ObjectKey, state: RetirementState) {
        if state == RetirementState::Owed { self.missing.push(key.clone()); }
    }

    fn admission(state: RetirementState) -> collection_step::Admission {
        use collection_step::Admission;
        match state {
            RetirementState::Settled => Admission::Settled,
            RetirementState::Open => Admission::Open,
            RetirementState::Owed => Admission::Owed,
        }
    }

    fn record_miss(&mut self, key: &ObjectKey, state: RetirementState, listed: bool, error: StorageError) -> Result<()> {
        use collection_step::RootMiss;
        match collection_step::root_miss(Self::admission(state), listed) {
            RootMiss::Ignore => {}
            RootMiss::Resume => self.missing.push(key.clone()),
            RootMiss::Refuse => return Err(error.into()),
        }
        Ok(())
    }

    fn include(
        &mut self, register: &RootRegister, target: Option<RegisteredRoot>, key: ObjectKey,
        decoded: durable_roots::ColdRoot, image: durable_roots::ColdImage,
    ) -> Result<()> {
        if let durable_roots::ColdRoot::Root(root) = &decoded
            && collection_w50_step::recovery_candidate(
                Some(history_floor::root_identity(root)) == target, registered_image(register, root, &image).is_some(),
            )
        {
            if collection_step::competes(self.selected().map(|(_, held)| held == root)) {
                return Err(Anomaly::from_code(rtdb_gc::errors::UNCERTIFIED_COVERAGE,
                    "A covered catalog has competing recovery images"));
            }
            self.selected = Some((key.clone(), root.clone()));
        }
        self.objects.push((key, decoded));
        Ok(())
    }

    fn covered_target(&self, member: Uuid, target: RegisteredRoot) -> Option<Covered> {
        if let Some((_, root)) = self.selected() {
            return Some(Covered::Image(Some(durable_roots::ColdRoot::Root(root.clone()))));
        }
        self.unopened(member, Some(target)).map(|(_, error)| Covered::Damaged(Some(target), error.clone()))
    }
}

fn registered_image<'a>(
    register: &'a RootRegister, root: &durable_roots::RootRef, image: &durable_roots::ColdImage,
) -> Option<PublishedRoot<'a>> {
    let identity = history_floor::root_identity(root);
    // Both callers opened this exact root through RootObject::stored,
    // which checked its bytes against the carried checkpoint's digest.
    let entry = register.published_image(identity, &image.basis.own()?.digest)?;
    if pass_step::reject_image(entry.object().is_some(), root.through.0, identity.0) { return None; }
    Some(entry)
}

/// What the newest published root of a database reads as.
pub(super) enum Covered {
    Image(Option<durable_roots::ColdRoot>),
    /// Every stored object of that root that was found is damaged. A later root replaces it. The head names a root by its
    /// digest alone, so it gives no copy. No root is named where it is the birth root.
    Damaged(Option<RegisteredRoot>, Anomaly),
}

/// Whether no birth object of `member` is stored that does not open.
async fn birth_opens(store: &UnitStore, member: Uuid) -> Result<bool> {
    Ok(!matches!(durable_roots::open_birth(store, member).await?, Some(Err(_))))
}

pub(super) async fn covered_image(store: &UnitStore, member: Uuid, cut: &RootSet) -> Result<Option<durable_roots::ColdRoot>> {
    match covered_root(store, member, cut).await? {
        Covered::Image(image) => Ok(image),
        Covered::Damaged(_, error) => Err(Anomaly::from_code(crate::errors::ROOT_DAMAGED,
            format!("The newest root object of {member} does not open: {error}"))),
    }
}

pub(super) async fn covered_root(store: &UnitStore, member: Uuid, cut: &RootSet) -> Result<Covered> {
    let Some(&target) = cut.published.last() else { return covered_birth(store, member).await };
    if let Some(register) = CollectionRecords::new(store).read_root_register(member).await?
        && disposal_plan::register_matches_cut(register.epoch, cut.registered_epoch, register.root_published().max() == Some(target))
    {
        let inventory = RootInventory::read(store, member, &register).await?;
        if let Some(covered) = inventory.covered_target(member, target) { return Ok(covered); }
    }
    Err(StorageError::MissingObject(durable_roots::roots_prefix_key(member)?.to_string()).into())
}

async fn covered_birth(store: &UnitStore, member: Uuid) -> Result<Covered> {
    Ok(match durable_roots::open_birth(store, member).await? {
        Some(Ok(image)) => Covered::Image(Some(image.decode()?)),
        Some(Err(error)) => Covered::Damaged(None, error),
        None => Covered::Image(None),
    })
}

async fn current_roots_with_limit(store: &UnitStore, member: Uuid, disposed: bool, limit: usize) -> Result<MemberRoots> {
    loop {
        if let Some(roots) = read_member_roots(store, member, disposed, limit).await? { return Ok(roots); }
    }
}

/// `None` when `member` published its first root while it was read.
async fn read_member_roots(store: &UnitStore, member: Uuid, disposed: bool, limit: usize) -> Result<Option<MemberRoots>> {
    // A pin is acquired before the checkpoint releases it, and birth references precede admission.
    let (mut cut, pending, fork_pins) = pinned_cut(store, member, limit).await?;
    let Some((birth, word)) = member_birth(store, member, &cut, disposed).await? else { return Ok(None) };
    let (unborn, ended) = (word == Word::Rootless, word == Word::Ended);
    cut.live.extend(birth);
    admit_entries(0, cut.live.len(), limit)?;
    Ok(Some(MemberRoots { cut, pending, fork_pins, birth, unborn, ended }))
}

async fn pinned_cut(
    store: &UnitStore, member: Uuid, limit: usize,
) -> Result<(RootSet, BTreeSet<RegisteredRoot>, BTreeSet<CatalogRoot>)> {
    let records = CollectionRecords::new(store);
    let register = records.read_root_register(member).await?;
    let pending: BTreeSet<_> = register.iter().flat_map(|register| register.pending().iter().copied()).collect();
    let mut cut = retained_cut(member, register.as_ref());
    exclude_inherited_birth(store, member, &mut cut).await?;
    admit_entries(0, cut.live.len(), limit)?;
    let manifest = lineage::lineage(store, member).await?;
    let fork_pins: BTreeSet<_> = manifest.edges.values().flat_map(|edge| edge.pinned())
        .map(|&(at, digest)| (member, at, digest)).collect();
    cut.live.extend(fork_pins.iter().copied());
    Ok((cut, pending, fork_pins))
}

async fn exclude_inherited_birth(store: &UnitStore, member: Uuid, cut: &mut RootSet) -> Result<()> {
    // The register names no owner. The successor of a lost replacement was born on a catalog of that one, which its birth and
    // its reference name, so nothing of its own lies at position zero.
    // A child that was born on a projection of its own does keep that catalog there.
    if !cut.live.iter().any(|&(_, at, _)| at == 0) { return Ok(()); }
    let incoming = lineage::incoming_birth_catalog(store, member).await?;
    if !collection_w50_step::owner_admitted(incoming.map(|(owner, _)| owner == member)) {
        cut.live.retain(|&(_, at, _)| at != 0);
    }
    Ok(())
}

async fn member_birth(
    store: &UnitStore, member: Uuid, cut: &RootSet, disposed: bool,
) -> Result<Option<(Option<CatalogRoot>, Word)>> {
    let records = CollectionRecords::new(store);
    if !collection_step::needs_birth(disposed, cut.published.len()) || records.has_final_retirement(member).await? {
        let ended = disposed || cut.published.is_empty();
        let word = if ended { Word::Ended } else { Word::Rooted };
        return Ok(Some((None, word)));
    }
    read_birth_image(store, member, cut).await
}

async fn read_birth_image(store: &UnitStore, member: Uuid, cut: &RootSet) -> Result<Option<(Option<CatalogRoot>, Word)>> {
    let Some(image) = covered_image(store, member, cut).await? else {
        // The first publication lets the birth object go, so the two readings can miss both.
        if !read_cut(store, member).await?.published.is_empty() { return Ok(None); }
        // It can also have ended since `disposed` was read.
        let word = if CollectionRecords::new(store).disposal_started(member).await? { Word::Ended } else { Word::Rootless };
        return Ok(Some((None, word)));
    };
    Ok(Some((birth_catalog(member, image), Word::Rooted)))
}

fn birth_catalog(member: Uuid, image: durable_roots::ColdRoot) -> Option<CatalogRoot> {
    match image {
        durable_roots::ColdRoot::Fork(fork) => Some((fork.catalog_owner(), fork.catalog_at().0, fork.catalog_root().digest)),
        durable_roots::ColdRoot::Root(root) => Some((member, root.root_publish.through.0, root.root_publish.root)),
        durable_roots::ColdRoot::Imported(imported) => Some((imported.owner, 0, imported.root_publish.root)),
        durable_roots::ColdRoot::Empty { .. } => None,
    }
}

async fn settle_one_birth_reference(
    store: &UnitStore, owner: Uuid, child: Uuid, reference: RegisteredRoot,
    unadmitted: &mut Vec<(Uuid, RegisteredRoot)>, held: &mut BTreeSet<RegisteredRoot>,
) -> Result<()> {
    let recorded = lineage::lineage(store, child).await?;
    match disposal_plan::judge_birth_reference(recorded.birth_refused(), recorded.birth_admitted()) {
        disposal_plan::BirthRefAction::RefuseDirectly => { lineage::refuse_birth(store, owner, child).await?; }
        disposal_plan::BirthRefAction::QueueUnadmitted => unadmitted.push((child, reference)),
        disposal_plan::BirthRefAction::CheckActive => {
            settle_active_birth(store, owner, child, reference, held).await?;
        }
    }
    Ok(())
}

async fn settle_active_birth(
    store: &UnitStore, owner: Uuid, child: Uuid, reference: RegisteredRoot, held: &mut BTreeSet<RegisteredRoot>,
) -> Result<()> {
    if !lineage::release_birth_root(store, owner, child).await?
        && !CollectionRecords::new(store).has_published_root(child).await?
    {
        if lineage::forget_unborn(store, child).await? {
            lineage::refuse_birth(store, owner, child).await?;
        } else {
            held.insert(reference);
        }
    }
    Ok(())
}

/// Refuses each birth that referenced a catalog of `owner` and stopped before its manifest admitted it, once nothing else
/// keeps that catalog. No timer and no attempt's account decides it: an attempt still running fails at its own admission,
/// and one that was admitted first keeps its reference ([`lineage::refuse_birth`]).
/// A reference to a catalog that is still kept costs nothing, so its birth is left to finish.
async fn settle_interrupted_births(store: &UnitStore, owner: Uuid, disposed: bool) -> Result<()> {
    let (mut unadmitted, mut held) = (Vec::new(), BTreeSet::new());
    for (child, reference) in lineage::birth_root_references(store, owner).await?.into_value() {
        settle_one_birth_reference(store, owner, child, reference, &mut unadmitted, &mut held).await?;
    }
    if unadmitted.is_empty() { return Ok(()); }
    let roots = current_roots(store, owner, disposed).await?;
    held.extend(roots.cut.live.into_iter().filter(|(database, ..)| *database == owner).map(|(_, at, digest)| (at, digest)));
    refuse_unheld_births(store, owner, unadmitted, &held).await
}

async fn refuse_unheld_births(
    store: &UnitStore, owner: Uuid, unadmitted: Vec<(Uuid, RegisteredRoot)>, held: &BTreeSet<RegisteredRoot>,
) -> Result<()> {
    for (child, reference) in unadmitted {
        if !held.contains(&reference) { lineage::refuse_birth(store, owner, child).await?; }
    }
    Ok(())
}

/// Pages for a fork edge that outlived its deadline: it keeps every file it pins until its birth is settled.
fn raise_unsettled_birth(parent: Uuid, child: &str, reason: &Anomaly) {
    tracing::error!(target: "rtdb::incident", %parent, %child, code = %reason.code.name, reason = %reason,
        "An expired fork edge stays open because its birth cannot be settled");
}

impl Reclamation<'_> {
    async fn predecessor_loss(&self, db: Uuid) -> Result<Option<(Uuid, ContinuedLoss)>> {
        let Some(lost) = self.lost_predecessor(db).await? else { return Ok(None) };
        Ok(self.read_loss(lost).await?.map(|loss| (lost, loss)))
    }

    /// Closes a settled child's edge from the lineage manifest of its parent `database` without waking the parent. The edge of a child that
    /// may still be born stays ([`lineage::close_edge`]), and the answer is whether none is left.
    /// A collection pass follows because the edge may have been the last reference to the roots it pinned.
    pub async fn close_fork_edge(&self, database: Uuid, child: Uuid) -> Result<bool> {
        if !lineage::close_edge(self.storage.store().as_ref(), database, child).await? { return Ok(false); }
        if let Err(error) = self.collect_db(database).await {
            tracing::warn!(%database, code = error.code.name, "Could not collect after a fork edge closed");
        }
        Ok(true)
    }

    /// Settles the birth behind `attempt`'s edge from `database` to `child` at the witnessed lower bound `lower`, and then
    /// closes that edge ([`lineage::close_birth_edge`]). Answers whether the attempt has no edge left.
    /// A collection pass follows only when the edge was removed. A birth that cannot be settled keeps its edge, and every
    /// try raises an incident with the reason.
    pub async fn close_fork_edge_attempt(
        &self, database: Uuid, child: Uuid, attempt: Uuid, lower: rtdb_domain::lapse::WitnessedLower,
    ) -> Result<bool> {
        match lineage::close_birth_edge(self.storage.store().as_ref(), database, child, attempt, Some(lower)).await {
            Ok(lineage::AttemptEdge::Absent) => Ok(true),
            Ok(lineage::AttemptEdge::Unsettled) => {
                raise_unsettled_birth(database, &lineage::edge_key(child), &lineage::birth_undecided());
                Ok(false)
            }
            Ok(lineage::AttemptEdge::Closed) => {
                self.collect_closed_edge(database).await;
                Ok(true)
            }
            Err(error) => {
                raise_unsettled_birth(database, &lineage::edge_key(child), &error);
                Err(error)
            }
        }
    }

    async fn collect_closed_edge(&self, database: Uuid) {
        if let Err(error) = self.collect_db(database).await {
            tracing::warn!(%database, code = error.code.name, "Could not collect after a fork birth edge closed");
        }
    }

    /// Settles what a stopped birth attempt left on `owner`'s lineage: finishes its link or unlink, removes the index
    /// entry it wrote for a child that has ended, and settles the birth behind each expired `BirthAttempt` edge under a
    /// keeper-witnessed lower bound before it closes that edge. One that cannot be settled stays, and raises an incident.
    /// Does not invoke a keeper round when no `BirthAttempt` edge is present.
    pub(crate) async fn settle_birth_attempts(&self, owner: Uuid) -> Result<()> {
        let store = self.storage.store().as_ref();
        lineage::settle_child_edit(store, owner).await?;
        lineage::forget_ended_children(store, owner).await?;
        if lineage::lineage(store, owner).await?.edges.is_empty() { return Ok(()); }
        if let Some(lower) = self.witnessed_lower(owner).await {
            for (child, reason) in lineage::settle_expired_edges(store, owner, lower).await?.unsettled {
                raise_unsettled_birth(owner, &child, &reason);
            }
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
    pub async fn collect_db(&self, db: Uuid) -> Result<Collected> {
        // An irreversible close survives the log, the register and the descriptor.
        // Settle its original target even if recovery cannot select an image.
        {
            let store = self.storage.store().as_ref();
            let directory = durable_roots::roots_prefix_key(db)?;
            let names = store.unsettled_names(&directory).await?;
            root_objects::resume_closed(store, self.storage.object_retirement(), &names).await?;
        }
        let Some(seen) = self.look(db).await? else {
            // A log that is not there authorizes no deletion. It ends no retirement of itself either, so what the row owes keeps the due.
            let mut collected = self.collect_after_head(db, false, None).await?;
            let row = CollectionRecords::new(self.storage.store().as_ref()).log_retirement(db).await?;
            collected.pending += usize::from(row.is_owed());
            return Ok(collected);
        };
        let seen = self.raise_parked_floor(seen).await?;
        self.collect_confirmed(&seen).await
    }

    /// One reading of `database`, or `None` where it has no log or its cell keeps no record of it yet.
    ///
    /// The record comes first, so an edit that names its revision is refused if anything changed while the log was read.
    pub(crate) async fn look(&self, database: Uuid) -> Result<Option<SeenDatabase>> {
        let id = DatabaseId::from(database);
        let Some(standing) = self.storage.standings().read(database).await.map_err(StorageRefusal::anomaly)? else { return Ok(None) };
        let Some(state) = self.time.state(id).await.map_err(StorageRefusal::anomaly)? else { return Ok(None) };
        let root = self.time.durable_root(id).await.map_err(StorageRefusal::anomaly)?;
        Ok(Some(SeenDatabase { database, standing, state, root }))
    }

    async fn parked_floor_candidate(&self, db: Uuid, root: &DurableRoot) -> Result<Option<RestorableFloor>> {
        let Some(witnessed) = self.witnessed_lower(db).await else { return Ok(None) };
        match self.storage.parked_retention_floor(self.time.as_ref(), db, root, witnessed).await {
            Ok(candidate) => Ok(Some(candidate)),
            Err(error) if collection_w50_step::defer_parked_floor(
                error.code == rtdb_fold_persisted::errors::ROOT_MALFORMED,
                error.code == crate::errors::ROOT_DAMAGED,
            ) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Raises the floor of a parked database as far as its root and a witness permit. The archive must hold the packet of the
    /// commit that the floor stands at, because its position is the boundary that the raise is judged at.
    async fn raise_parked_floor(&self, seen: SeenDatabase) -> Result<SeenDatabase> {
        let db = seen.database;
        let Some(root) = seen.parked_root() else { return Ok(seen) };
        let Some(candidate) = self.parked_floor_candidate(db, root).await? else { return Ok(seen) };
        if !collection_step::raises_floor(candidate.position, seen.floor().position) { return Ok(seen); }
        let through = root.cursor().through();
        self.publish_parked_floor(seen, candidate, through).await
    }

    async fn publish_parked_floor(&self, seen: SeenDatabase, candidate: RestorableFloor, through: Lsn) -> Result<SeenDatabase> {
        let db = seen.database;
        let position = rtdb_storage_encoding::coord::Version(candidate.position);
        let archive = rtdb_reclaim_ledger::seal_archive::Archive::new(
            self.storage.store().as_ref(), self.storage.domain_name(), db, self.time.as_ref(),
        );
        let Some((frame, _)) = archive.home(position, through).await? else {
            return Err(Anomaly::from_code(crate::errors::SEAL_UNAVAILABLE, "The packet of the parked floor is unavailable"));
        };
        let floor = RaisedFloor { position, time_micros: candidate.time_micros, frame };
        let standing = self.storage.standings().raise_floor(db, seen.standing.revision, floor, Some(through)).await
            .map_err(MutationError::anomaly)?;
        Ok(SeenDatabase { standing, ..seen })
    }

    async fn collect_confirmed(&self, seen: &SeenDatabase) -> Result<Collected> {
        let database = seen.database;
        if !matches!(seen.standing.phase, Phase::Ended(End::Lost { .. })) { return self.collect_standing(seen).await; }
        let Some(lost) = self.read_loss(database).await? else {
            return Ok(Collected { deleted: 0, pending: 1, revisit: None });
        };
        self.settle_lost_issuer(lost).await?;
        self.collect_loss(database, lost).await
    }

    async fn collect_loss(&self, database: Uuid, lost: ContinuedLoss) -> Result<Collected> {
        match self.release_lost(lost).await {
            Ok(mut collected) => {
                collected.pending += usize::from(self.lost_retirement_pending(lost).await?);
                Ok(collected)
            }
            Err(LossReleaseRefusal::Await(
                rtdb_reclaim::AwaitReason::SuccessorUnrooted { .. } | rtdb_reclaim::AwaitReason::UncertifiedCoverage
                | rtdb_reclaim::AwaitReason::LineageHoldsRemain,
            )) => Ok(Collected { deleted: 0, pending: 1, revisit: None }),
            Err(error) => Err(error.into_anomaly(database)),
        }
    }

    /// Recheck both the parked position and its digest before requesting a trim.
    async fn parked_root(&self, database: Uuid) -> Result<Option<DurableRoot>> {
        Ok(self.look(database).await?.and_then(|seen| seen.parked_root().cloned()))
    }

    async fn retire_parked_log(&self, database: Uuid) -> Result<bool> {
        let store = self.storage.store().as_ref();
        let records = CollectionRecords::new(store);
        let row = records.log_retirement(database).await?;
        let Some(root) = self.parked_root(database).await? else { return Ok(row.is_owed()) };
        let through = root.cursor().through();
        if !collection_w50_step::retire_checkpoint(row.is_owed(), row.through().0, through.0) {
            return Ok(row.is_owed());
        }
        self.trim_checkpoint(database, root, &records).await
    }

    async fn trim_checkpoint(&self, database: Uuid, root: DurableRoot, records: &CollectionRecords<'_>) -> Result<bool> {
        let store = self.storage.store().as_ref();
        let through = root.cursor().through();
        let Some(accounted) = rtdb_reclaim_ledger::seal_archive::AccountedHistory::read(
            store, self.storage.domain_name(), database, through,
        ).await? else { return Ok(true) };
        let Some(basis) = self.parked_trim_basis(records, root).await? else { return Ok(true) };
        Ok(records.retire_through(self.time.as_ref(), &basis, &accounted).await?.is_owed())
    }

    async fn parked_trim_basis(&self, records: &CollectionRecords<'_>, root: DurableRoot) -> Result<Option<TrimBasis>> {
        let roots = durable_roots::StoredRoots(self.storage.store().as_ref());
        match records.trim_basis(self.time.as_ref(), TrimEvidence::Parked(root), &roots).await {
            Ok(Ok(basis)) => Ok(Some(basis)),
            Ok(Err(TrimRefusal::Unregistered | TrimRefusal::Unnamed)) => Ok(None),
            Err(error) if collection_w50_step::defer_parked_floor(
                error.code == rtdb_fold_persisted::errors::ROOT_MALFORMED, error.code == rtdb_reclaim_ledger::errors::ROOT_REGISTRY,
            ) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// The pass over a database that has no successor of a loss.
    async fn collect_standing(&self, seen: &SeenDatabase) -> Result<Collected> {
        let pending_keys = usize::from(self.retire_parked_log(seen.database).await?);
        if !seen.ended() && !self.recovery_ready(seen).await? {
            // The pass stays owed, and `history_writer_needed` asks the writer for the root that replaces the damaged one.
            return Ok(Collected { deleted: 0, pending: pending_keys + 1, revisit: None });
        }
        // A log can be lost before the cell records it.
        let lost = matches!(seen.state, State::Lost { .. });
        let mut collected = self.collect_after_head(seen.database, lost, Some(seen)).await?;
        self.certify_collected(seen, lost, pending_keys, &mut collected).await?;
        Ok(collected)
    }

    async fn recovery_ready(&self, seen: &SeenDatabase) -> Result<bool> {
        match self.ship_recovery_checkpoint(seen.database).await {
            Ok(ready) => Ok(ready),
            // The objects of the last complete point stay, also past the deadline of an erase, until the custodian of the
            // legal holds lets them go. The ledger of the erases is no part of a point.
            Err(error) if error.code == crate::errors::RECOVERY_POINT_INCOMPLETE => {
                self.tend_ledger(seen, &mut Collected::default()).await?;
                self.let_late_erases_go(seen, &error).await?;
                return Err(error);
            }
            Err(error) => return Err(error),
        }
    }

    async fn certify_collected(
        &self, seen: &SeenDatabase, lost: bool, pending_keys: usize, collected: &mut Collected,
    ) -> Result<()> {
        if !lost && self.certify_history_collection(seen, collected.pending).await? {
            collected.pending += 1;
        }
        self.tend_ledger(seen, collected).await?;
        collected.pending += pending_keys;
        Ok(())
    }

    /// Looks for a lost entry of the erase ledger, and removes the held answers and the erases that are retired.
    fn tend_ledger<'b>(&'b self, seen: &'b SeenDatabase, collected: &'b mut Collected) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'b>> {
        Box::pin(async move {
        // A quiet database claims nothing, and no reader may open it. So each of its passes looks for a missing entry, also
        // after its end while relatives still read its ledger.
        self.storage.active_erases(seen.database).await?;
        if self.storage.raise_silent_ledger(seen.database).await? {
            let again = self.time.observe().await?.upper().after_at_the_latest(SILENT_LEDGER_REPEAT.as_micros() as u64);
            collected.revisit = Some(Timestamp(disposal_plan::earliest_timestamp(collected.revisit.map(|at| at.0), again.0)));
        }
        if !seen.ended() {
            collected.deleted += rtdb_reclaim_ledger::held_answers::HeldAnswers::new(
                self.storage.store().ephemeral_custody(), seen.database, self.storage.object_names(seen.database).await?,
            ).collect_retired(self.storage.object_retirement()).await?;
            let retired = self.retire_erases(seen.database).await?;
            collected.deleted += retired.deleted;
            collected.pending += retired.pending;
        }
        Ok(())
        })
    }

    /// Publishes a checked registered checkpoint after all the pages and files its catalog reaches. `false` when the object
    /// of the newest published root, or of the birth root of a database that published none, is damaged: nothing may be
    /// collected against a root that does not open.
    ///
    /// The root object goes last, and that it is there says that the point is complete. So an object that cannot be shipped
    /// whole keeps it back, and the pass refuses `rtdb.erasure/recovery-point-incomplete` after it shipped all the others.
    /// What the last complete point holds is neither read nor sent again, and neither is what this process saw arrive for a
    /// point that is still incomplete.
    async fn ship_recovery_checkpoint(&self, db: Uuid) -> Result<bool> {
        let store = self.storage.store();
        let records = CollectionRecords::new(store);
        let published = records.read_root_register(db).await?
            .and_then(|register| register.root_published().max().map(|newest| (register, newest)));
        let Some((register, newest)) = published else { return birth_opens(store, db).await };
        let inventory = RootInventory::read(store, db, &register).await?;
        if let Some(ready) = collection_w50_step::checkpoint_ready(
            inventory.unopened(db, Some(newest)).is_some(), store.has_recovery_history(),
        ) {
            return Ok(ready);
        }
        self.ship_selected(db, register, &inventory).await
    }

    async fn ship_selected(&self, db: Uuid, register: RootRegister, inventory: &RootInventory) -> Result<bool> {
        let store = self.storage.store();
        let Some((key, root)) = inventory.selected() else {
            return Err(StorageError::MissingObject(durable_roots::roots_prefix_key(db)?.to_string()).into());
        };
        let (through, digest) = history_floor::root_identity(root);
        let bytes = store.read_object(key, ObjectRead::Fresh).await?;
        let end = Self::checkpoint_end(db, key, &bytes)?;
        let cache = crate::storage::page_cache(self.storage.options());
        let held = self.held_by_last_point(db, &cache).await?;
        self.ship_reached(db, (through, digest), end, &held, &cache).await?;
        self.ship_root(db, register, end, key, bytes, &held).await
    }

    fn checkpoint_end(db: Uuid, key: &ObjectKey, bytes: &[u8]) -> Result<Lsn> {
        let image = durable_roots::RootObject::stored(db, key, bytes)?;
        let invalid = || StorageRefusal::IntegrityFault.anomaly();
        let cut = *image.basis.own().ok_or_else(invalid)?;
        if !checkpoint_step::stands_for(
            cut.database == db, cut.digest == image.digest(),
            durable_roots::root_key_position(db, key).map(|at| at.0), cut.through.0,
        ) {
            return Err(invalid());
        }
        Ok(cut.through)
    }

    /// Ships what the pages of the root at `end` name, apart from what is `held`. Refuses where an object is missing.
    async fn ship_reached(
        &self, db: Uuid, (through, digest): RegisteredRoot, end: Lsn,
        held: &BTreeMap<ObjectKey, Recorded>, cache: &Arc<PageCache>,
    ) -> Result<()> {
        let store = self.storage.store();
        let mut copied = BTreeSet::new();
        let missing = std::sync::Mutex::new(MissingObjects::default());
        let misses = |error: Anomaly| missing.lock().unwrap_or_else(PoisonError::into_inner).add(&error);
        let walked = visit_catalog_objects(self.storage, &[db_root(db, through, digest)], Names::Current, cache, |object| {
            let new = Self::needs_shipment(held, store.saw_recovery_copy(&object), &mut copied, &object);
            let misses = &misses;
            async move {
                if new && let Shipment::Missing(error) = store.ship_recovery_object(&object).await? { misses(error); }
                Ok(true)
            }
        }).await;
        if let Some(gap) = walk_gap(walked)? { misses(gap); }
        missing.into_inner().unwrap_or_else(PoisonError::into_inner).none(db, end)?;
        Ok(())
    }

    fn needs_shipment(
        held: &BTreeMap<ObjectKey, Recorded>, seen: bool, copied: &mut BTreeSet<ObjectKey>, object: &Reached,
    ) -> bool {
        let retained = held.get(&object.key) == Some(&object.recorded);
        collection_step::needs_copy(retained, seen) && copied.insert(object.key.clone())
    }

    /// Ships the root object itself, after everything that it names.
    async fn ship_root(
        &self, db: Uuid, register: RootRegister, end: Lsn, key: &ObjectKey, bytes: bytes::Bytes,
        held: &BTreeMap<ObjectKey, Recorded>,
    ) -> Result<bool> {
        let store = self.storage.store();
        let records = CollectionRecords::new(store);
        // The name of the object covers the bytes that were read and checked above.
        let object = Reached { key: key.clone(), recorded: Recorded::Stored(rtdb_store::sha256(&bytes)) };
        if held.get(key) == Some(&object.recorded) { return Ok(true); }
        // The shipment can stop here for any time and arrive after the root was replaced. So it is announced before the
        // register is read again: a pass that deletes reads the register first and the announcements after it. Either it
        // finds this one, or this pass finds the newer root and sends nothing.
        store.announce_recovery_point(key).await?;
        if records.read_root_register(db).await?.as_ref() == Some(&register)
            && let Shipment::Missing(error) = store.ship_recovery_object(&object).await?
        {
            let mut missing = MissingObjects::default();
            missing.add(&error);
            missing.none(db, end)?;
        }
        Ok(true)
    }

    /// What the last complete recovery point holds: its root object, and what that root's own pages name, each with what is
    /// recorded of it. What an erase put in place of an object since then is not in the answer, and an object that is missing
    /// from the answer is only sent again.
    async fn held_by_last_point(&self, db: Uuid, cache: &Arc<PageCache>) -> Result<BTreeMap<ObjectKey, Recorded>> {
        let Some(LastPoint { object, root }) = self.recovery_claims(db).await?.complete else { return Ok(BTreeMap::new()) };
        let (mut held, _) = self.named_by(db, root, cache).await?;
        held.insert(object.key, object.recorded);
        Ok(held)
    }

    /// What the own pages of `root` name, and whether every page said what it names.
    async fn named_by(
        &self, db: Uuid, (through, digest): RegisteredRoot, cache: &Arc<PageCache>,
    ) -> Result<(BTreeMap<ObjectKey, Recorded>, bool)> {
        let mut named = BTreeMap::new();
        let walked = visit_catalog_objects(self.storage, &[db_root(db, through, digest)], Names::Own, cache, |object| {
            named.insert(object.key, object.recorded);
            ready(Ok(true))
        }).await;
        Ok((named, walk_gap(walked)?.is_none()))
    }

    pub(crate) fn collect_after_head<'b>(
        &'b self, db: Uuid, lost: bool, seen: Option<&'b SeenDatabase>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Collected>> + Send + 'b>> {
        Box::pin(async move {
        let store = self.storage.store().as_ref();
        let disposal = disposal(store, db).await?;
        self.settle_birth_attempts(db).await?;
        settle_interrupted_births(store, db, matches!(disposal, Disposal::Disposing)).await?;
        // A child whose receipt fails keeps what it holds and stops nothing else of this database. Its error is told at the end.
        let children = self.prune_settled_disposing_children(db).await;
        let mut collected = self.collect_after_children(db, lost, seen, disposal).await?;
        collected.pending += children?;
        Ok(collected)
        })
    }

    async fn collect_after_children(
        &self, db: Uuid, lost: bool, seen: Option<&SeenDatabase>, disposal: Disposal,
    ) -> Result<Collected> {
        let records = CollectionRecords::new(self.storage.store().as_ref());
        match disposal {
            Disposal::Disposing => return Ok(self.dispose_pass(db).await?.0),
            Disposal::Absent => return Ok(Collected::default()),
            Disposal::Undisposed => {}
        }
        self.collect_undisposed(db, lost, seen, &records).await
    }

    async fn collect_undisposed(
        &self, db: Uuid, lost: bool, seen: Option<&SeenDatabase>, records: &CollectionRecords<'_>,
    ) -> Result<Collected> {
        if let Some(final_record) = records.final_retirement(db).await? {
            return self.enter_disposal(db, seen, final_record).await;
        } else if lost {
            return Ok(Collected::default());
        }
        self.collect_retired(db, seen).await
    }

    /// Takes a database with its final retirement into its disposal, or collects it as before where that cannot begin yet.
    async fn enter_disposal(
        &self, db: Uuid, seen: Option<&SeenDatabase>, final_record: FinalRetirement,
    ) -> Result<Collected> {
        let store = self.storage.store().as_ref();
        let records = CollectionRecords::new(store);
        refuse_owner_references(store, db).await?;
        let verdict = disposal_evidence::verdict(self, db, Ending::Recorded).await?;
        if let DisposalVerdict::Retire(plan) = verdict
            && let Some(parent) = plan.parent_for_tombstone
        {
            records.write_tombstone(plan.database, parent, final_record.ending).await?;
            return Ok(self.dispose_pass(db).await?.0);
        }
        self.delete_root_register_with_leases(db).await?;
        self.collect_retired(db, seen).await
    }

    /// Resume the child's own prepared completion after tombstone removal. A blocked or
    /// unreadable child cannot prevent the other children from publishing their receipts.
    pub(super) async fn prune_settled_disposing_children(&self, parent: Uuid) -> Result<usize> {
        let store = self.storage.store().as_ref();
        let records = CollectionRecords::new(store);
        let mut pending = 0;
        let mut failure = None;
        for child in lineage::disposing_children(store, parent).await? {
            match records.release_disposed_child(parent, child, self.storage.object_retirement()).await {
                Ok(released) => pending += usize::from(!released),
                Err(error) => { failure.get_or_insert(error); }
            }
        }
        failure.map_or(Ok(pending), Err)
    }

    /// The ledger refreshes each disposed payload's lease before removing its custody marker.
    async fn delete_root_register_with_leases(&self, db_id: Uuid) -> Result<()> {
        let records = CollectionRecords::new(self.storage.store().as_ref());
        // Without a stored ending another pass finished this disposal, and the register went first.
        let Some(ended) = records.stored_ending(db_id).await? else { return Ok(()) };
        records.delete_root_register(&ended, &self.time).await
    }

    async fn collect_lost_payloads(
        &self, family: &mut Reachability<'_>, db: Uuid, ending: DisposalEnd,
        collected: &mut Collected,
    ) -> Result<()> {
        if ending != DisposalEnd::DeclaredLoss { return Ok(()); }
        // Retires hot-epoch staged payload keys of a lost database that neither its successor nor any
        // fork holds, without waiting for the successor to end.
        collected.deleted += self.retire_unheld_lost_payloads(family, db).await?;
        Ok(())
    }

    async fn collect_retired(
        &self, db: Uuid, seen: Option<&SeenDatabase>,
    ) -> Result<Collected> {
        let store = self.storage.store().as_ref();
        let collection = CollectionRecords::new(store);
        if self.awaits_lost_cut(db).await? {
            return Ok(Collected { deleted: 0, pending: 1, revisit: None });
        }
        let late = self.delete_late_roots(db).await?;
        let records = collection.retirements(db).await?;
        let mut family = Reachability::of(self, db).await?;
        self.transfer_rooted_writers(&mut family, db, &records).await?;
        // A superseded root object goes before the files only it reaches.
        let superseded = self.retire_superseded(db, seen).await?;
        let mut collected = self.settle_records(&mut family, db, records).await?;
        collected.deleted += superseded + late;
        let ended = self.settle_end(&mut family, db, &collection, &mut collected).await?;
        let orphans = self.collect_orphans(&mut family, db, seen).await?;
        collected.count(&orphans);
        collected.revisit = orphans.revisit;
        collected.deleted += self.sweep_retired_catalog_pages(&mut family, db, ended).await?;
        Ok(collected)
    }

    async fn retire_superseded(&self, db: Uuid, seen: Option<&SeenDatabase>) -> Result<usize> {
        let Some(seen) = seen else { return Ok(0) };
        let cache = crate::storage::page_cache(self.storage.options());
        root_objects::retire_root_objects(
            self.storage.store(), self.storage.object_retirement(), self.storage.domain_name(),
            self.storage.object_names(db).await?, cache, db, self.witnessed_lower(db).await, seen, self.time.as_ref(), self.storage.head_codec(),
            None,
        ).await
    }

    async fn settle_end(
        &self, family: &mut Reachability<'_>, db: Uuid, collection: &CollectionRecords<'_>, collected: &mut Collected,
    ) -> Result<bool> {
        let mut ended = family.disposed;
        if let Some(final_record) = collection.final_retirement(db).await? {
            ended = true;
            let final_collected = self.settle_final_retirement(family, db, &final_record).await?;
            collected.count(&final_collected);
            self.collect_lost_payloads(family, db, final_record.ending, collected).await?;
        }
        Ok(ended)
    }

    /// Deletes the root objects that a send stored after their names had closed, and answers how many went. No reader takes
    /// one ([`durable_roots::read_open_root`]), but the files of its root wait until it is gone ([`Self::withdrawn_roots`]).
    /// One that cannot go now is reported and holds nothing else back.
    async fn delete_late_roots(&self, db: Uuid) -> Result<usize> {
        let store = self.storage.store().as_ref();
        let mut deleted = 0;
        for key in durable_roots::root_keys(store, db).await? {
            if !store.name_is_closed(&key).await? { continue; }
            match self.storage.object_retirement().retire(store, &key).await {
                Ok(_) => deleted += 1,
                Err(error) => {
                    tracing::warn!(database = %db, object = %key, code = error.code.name, "A late root object could not be deleted");
                    self.report_unsettled(db, [&key]);
                }
            }
        }
        Ok(deleted)
    }

    async fn retire_one_lost_payload(
        &self, family: &mut Reachability<'_>, collection: &CollectionRecords<'_>, db: Uuid,
        payload: rtdb_reclaim_ledger::collection::StagedPayloadKey, lineage: &mut Option<Uuid>,
    ) -> Result<bool> {
        let store = self.storage.store().as_ref();
        let object = ObjectKey::new(payload.address.to_string())?;
        if family.reader(db, &object, ReachReaders::OtherThan(db)).await?.is_some() { return Ok(false); }
        if !self.outlives_points(family, db, &object).await? { return Ok(false); }
        let founder = Self::payload_founder(store, db, lineage).await?;
        if payload.seal.lineage.0 != founder.into_bytes() {
            return Err(Anomaly::from_code(
                rtdb_reclaim_ledger::errors::COLLECTION_KEY,
                "The lost database holds staged custody of a foreign lineage",
            ));
        }
        collection.retire_staged_payload(db, payload, &self.time).await?;
        Ok(true)
    }

    async fn payload_founder(store: &UnitStore, db: Uuid, lineage: &mut Option<Uuid>) -> Result<Uuid> {
        Ok(match *lineage {
            Some(founder) => founder,
            None => *lineage.insert(birth_records::lineage_of(store, db).await?),
        })
    }

    /// Retires hot-epoch staged payload keys of a declared-loss (or disposing) database that no other live
    /// member (such as its successor or a fork) still reaches through its staging root.
    async fn retire_unheld_lost_payloads(&self, family: &mut Reachability<'_>, db: Uuid) -> Result<usize> {
        let collection = CollectionRecords::new(self.storage.store().as_ref());
        let (mut walk, mut lineage, mut retired) = (rtdb_blob::ListingWalk::begin(), None, 0usize);
        while let Some(page) = collection.staged_payload_page(db, &mut walk).await? {
            // No admission closes a payload address. A payload that no other member holds now gets no holder later: the
            // database is lost, so nobody forks it, and every other holder takes the payload over from one that holds it.
            // So one reading of the family serves the page.
            if !page.is_empty() { family.refresh(db).await?; }
            for payload in page {
                retired += usize::from(self.retire_one_lost_payload(family, &collection, db, payload, &mut lineage).await?);
            }
        }
        Ok(retired)
    }

    /// A fresh keeper lower bound judges pin expiry without waking the database. `None` where the round fails:
    /// only the database's folded witness judges its pins then, which retires late, never early.
    async fn witnessed_lower(&self, db: Uuid) -> Option<rtdb_domain::lapse::WitnessedLower> {
        match self.time.observe().await {
            Ok(witnessed) => Some(rtdb_domain::lapse::WitnessedLower::from_persisted_widened(witnessed.lower())),
            Err(error) => {
                tracing::debug!(database = %db, code = error.code.name, "No keeper witness for collection; pins are judged by the folded one");
                None
            }
        }
    }

    async fn transfer_rooted_writers(
        &self, family: &mut Reachability<'_>, db: Uuid, records: &[(ObjectKey, Retirement)],
    ) -> Result<()> {
        let collection = CollectionRecords::new(self.storage.store().as_ref());
        let claims = collection.claims(db).await?;
        if !collection_w50_step::writer_transfer_work(claims.len()) { return Ok(()); }
        family.refresh(db).await?;
        let rooted = self.rooted_writers(family, db, records, &claims).await?;
        if collection_w50_step::writer_transfer_work(rooted.len()) {
            self.transfer_writers(db, rooted, &claims).await?;
        }
        Ok(())
    }

    /// Carries out `db`'s retirement records: for each, in root order, deletes every object it retires that no current
    /// root of the lineage reaches, then the record once none is left. Untags first what a root of `db` that was
    /// published adds, since reachability governs it from then on.
    async fn settle_records(
        &self, family: &mut Reachability<'_>, db: Uuid, records: Vec<(ObjectKey, Retirement)>,
    ) -> Result<Collected> {
        let store = self.storage.store().as_ref();
        let collection = CollectionRecords::new(store);
        if pass_step::settles_nothing(records.len(), family.root_set.published.len()) {
            return Ok(Collected::default());
        }
        let claims = collection.claims(db).await?;
        family.refresh(db).await?;
        let rooted = self.rooted_writers(family, db, &records, &claims).await?;
        let transferred = !rooted.is_empty();
        self.transfer_writers(db, rooted, &claims).await?;
        let claims = if transferred { collection.claims(db).await? } else { claims };
        self.settle_batches(family, db, records, &claims).await
    }

    async fn chain_names(&self, db: Uuid, records: usize, retired: usize) -> Option<rtdb_keys::lineage::ObjectNameKey> {
        if collection_w50_step::needs_chain_names(records, retired) {
            self.storage.object_names(db).await.inspect_err(|error| {
                tracing::warn!(database = %db, code = error.code.name, "Retirement chain page evidence is unavailable");
            }).ok()
        } else {
            None
        }
    }

    fn chain_page(db: Uuid, (at, digest): RegisteredRoot, names: Option<&rtdb_keys::lineage::ObjectNameKey>) -> Option<ObjectKey> {
        names.and_then(|names| rtdb_catalog::page_names::root_key(&root_ref(db, Lsn(at), digest), names).ok())
    }

    async fn writer_root(
        &self, family: &Reachability<'_>, db: Uuid, key: &ObjectKey, names: Option<&rtdb_keys::lineage::ObjectNameKey>,
        landed: &BTreeSet<RegisteredRoot>, retired: &BTreeSet<ObjectKey>,
    ) -> Result<Option<Rooted>> {
        if let RootCustody::Covered(held) = self.root_custody(family, db, key).await? {
            return Ok(Some(held));
        }
        let Some(root) = durable_roots::root_key_identity(db, key) else { return Ok(None) };
        let by_page = Self::chain_page(db, root, names).is_some_and(|page| retired.contains(&page));
        Ok(collection_w50_step::landed_root(landed.contains(&root), by_page).then(|| Rooted::landed(key.clone())))
    }

    fn writer_keys(claims: &BTreeMap<ObjectKey, Vec<Claim>>) -> impl Iterator<Item = &ObjectKey> {
        claims.iter().filter_map(|(key, owners)| {
            owners.iter().any(|claim| matches!(claim.claimant, Claimant::WriterEpoch { .. })).then_some(key)
        })
    }

    /// Walks backward from `family.root_set.published` (and any `FinalRetirement`) through `records` so roots and
    /// objects that landed in the published chain and were later trimmed out of `RootRegister::published` still
    /// transfer their `WriterEpoch` upload claims to reachability, without untagging unpublished uploads.
    async fn landed_chain(
        &self, family: &Reachability<'_>, db: Uuid, records: &[(ObjectKey, Retirement)],
    ) -> Result<(BTreeSet<RegisteredRoot>, BTreeSet<ObjectKey>, BTreeSet<ObjectKey>, Option<rtdb_keys::lineage::ObjectNameKey>)> {
        let mut landed: BTreeSet<RegisteredRoot> = family.root_set.published.clone();
        let mut landed_added = BTreeSet::new();
        let mut landed_retired = BTreeSet::new();
        if let Some(final_record) = CollectionRecords::new(self.storage.store().as_ref()).final_retirement(db).await? {
            landed_retired.extend(final_record.retired_keys());
        }
        let names = self.chain_names(db, records.len(), landed_retired.len()).await;
        let mut pending: Vec<_> = records.iter().map(|(_, record)| {
            (record, Self::chain_page(db, (record.at, record.root), names.as_ref()))
        }).collect();
        while Self::extend_landed_chain(&mut pending, &mut landed, &mut landed_added, &mut landed_retired) {}
        Ok((landed, landed_added, landed_retired, names))
    }

    fn extend_landed_chain(
        pending: &mut Vec<(&Retirement, Option<ObjectKey>)>, landed: &mut BTreeSet<RegisteredRoot>,
        added: &mut BTreeSet<ObjectKey>, retired: &mut BTreeSet<ObjectKey>,
    ) -> bool {
        let before = pending.len();
        pending.retain(|(record, page)| {
            let root = (record.at, record.root);
            let by_page = page.as_ref().is_some_and(|key| retired.contains(key));
            if !collection_w50_step::landed_root(landed.contains(&root), by_page) { return true; }
            landed.insert(root);
            added.extend(record.added_keys());
            retired.extend(record.retired_keys());
            false
        });
        pending.len() < before
    }

    async fn rooted_writers(
        &self, family: &mut Reachability<'_>, db: Uuid, records: &[(ObjectKey, Retirement)], claims: &BTreeMap<ObjectKey, Vec<Claim>>,
    ) -> Result<Vec<Rooted>> {
        // A delta can already have drained before coverage lands. Start from outstanding
        // writer claims, then authenticate membership against this cut alone.
        let mut writers = Self::writer_keys(claims).peekable();
        if writers.peek().is_none() { return Ok(Vec::new()); }
        let (landed, landed_added, landed_retired, names) = self.landed_chain(family, db, records).await?;
        let mut candidates = BTreeSet::new();
        let mut archive_candidates = Vec::new();
        let mut rooted = Vec::new();
        for key in writers {
            if durable_roots::root_key_position(db, key).is_some() {
                rooted.extend(self.writer_root(family, db, key, names.as_ref(), &landed, &landed_retired).await?);
            } else {
                self.classify_writer(db, key, (&landed_added, &landed_retired), &mut archive_candidates, &mut rooted, &mut candidates);
            }
        }
        self.append_indexed_packs(db, archive_candidates, &mut rooted).await?;
        rooted.extend(self.in_published_roots(family, db, candidates).await?);
        Ok(rooted)
    }

    fn classify_writer(
        &self, db: Uuid, key: &ObjectKey, (added, retired): (&BTreeSet<ObjectKey>, &BTreeSet<ObjectKey>),
        archives: &mut Vec<ObjectKey>, rooted: &mut Vec<Rooted>, candidates: &mut BTreeSet<ObjectKey>,
    ) {
        if rtdb_reclaim_ledger::receipt_seals::owns(self.storage.domain_name(), db, key) {
            archives.push(key.clone());
        } else if collection_w50_step::landed_object(added.contains(key), retired.contains(key)) {
            rooted.push(Rooted::landed(key.clone()));
        } else {
            candidates.insert(key.clone());
        }
    }

    async fn append_indexed_packs(
        &self, db: Uuid, archive_candidates: Vec<ObjectKey>, rooted: &mut Vec<Rooted>,
    ) -> Result<()> {
        if collection_w50_step::writer_transfer_work(archive_candidates.len()) {
            let archive = rtdb_reclaim_ledger::seal_archive::Archive::new(
                self.storage.store().as_ref(), self.storage.domain_name(), db, self.time.as_ref(),
            );
            let indexed = archive.indexed_keys().await?;
            for key in archive_candidates {
                if indexed.contains(&key) {
                    rooted.push(Rooted::indexed_pack(key));
                }
            }
        }
        Ok(())
    }

    async fn transfer_writers(&self, db: Uuid, rooted: Vec<Rooted>, claims: &BTreeMap<ObjectKey, Vec<Claim>>) -> Result<()> {
        let collection = CollectionRecords::new(self.storage.store().as_ref());
        let (seals, damaged) = self.read_seals(rooted.iter().map(Rooted::object)).await?;
        // Only a seal shows that the keyring covers the object, so the claim of a damaged one stays.
        self.report_unsettled(db, damaged.iter().copied());
        let writer_claims: Vec<_> = rooted.iter()
            .filter(|held| !damaged.contains(held.object()))
            .map(|held| Self::writer_claims(held, claims, &seals))
            .collect::<Result<_>>()?;
        drop((seals, damaged));
        let batch: Vec<(&Rooted, Option<UnitSeal>, &[Claim])> = writer_claims.iter()
            .map(|(held, seal, writer)| (*held, *seal, writer.as_ref()))
            .collect();
        self.release_rooted(&collection, db, &batch).await
    }

    fn writer_claims<'r, 'a>(
        held: &'r Rooted, claims: &'a BTreeMap<ObjectKey, Vec<Claim>>, seals: &BTreeMap<&ObjectKey, UnitSeal>,
    ) -> Result<(&'r Rooted, Option<UnitSeal>, Cow<'a, [Claim]>)> {
        let key = held.object();
        let owners = claims.get(key).ok_or_else(|| Anomaly::from_code(rtdb_gc::errors::UNCERTIFIED_COVERAGE,
            format!("The rooted object {key} has no listed claims")))?;
        let writer = partition_claims(owners, |claim| matches!(claim.claimant, Claimant::WriterEpoch { .. }), |_| {});
        let seal = seals.get(key).copied();
        Ok((held, seal, writer))
    }

    async fn settle_batches(
        &self, family: &mut Reachability<'_>, db: Uuid, records: Vec<(ObjectKey, Retirement)>, claims: &BTreeMap<ObjectKey, Vec<Claim>>,
    ) -> Result<Collected> {
        let mut collected = Collected::default();
        let (mut together, mut named) = (Vec::new(), BTreeSet::new());
        for (record_key, record) in records {
            let Some(retiring) = self.prepare_record(family, db, record_key, record, claims).await? else {
                collected.pending += 1;
                continue;
            };
            // The close of a name for one record refuses the probe of another, so two that share a name go apart.
            if Self::starts_batch(&named, &retiring.objects) {
                collected.count(&self.settle_retired_objects(family, db, std::mem::take(&mut together), claims).await?);
                named.clear();
            }
            named.extend(retiring.objects.iter().cloned());
            together.push(retiring);
        }
        collected.count(&self.settle_retired_objects(family, db, together, claims).await?);
        Ok(collected)
    }

    fn starts_batch(named: &BTreeSet<ObjectKey>, objects: &[ObjectKey]) -> bool {
        collection_w50_step::separate_batch(
            named.len(), objects.len(), PROBED_TOGETHER, objects.iter().any(|key| named.contains(key)),
        )
    }

    async fn prepare_record(
        &self, family: &Reachability<'_>, db: Uuid, record_key: ObjectKey, record: Retirement, claims: &BTreeMap<ObjectKey, Vec<Claim>>,
    ) -> Result<Option<Retiring<'_>>> {
        let store = self.storage.store().as_ref();
        let collection = CollectionRecords::new(store);
        if family.root_set.holds_before(db, record.at) {
            return Ok(None);
        }
        let recorded = &record.retired;
        let added = record.added.iter().map(RetiredObject::key).collect();
        let walked = super::erasure::retirement_successors(
            store, self.storage.units(), record.retired_keys(), claims, &Retirement::seal_lookup([&record]),
        ).await?;
        let objects = &walked.seen().objects;
        self.report_unsettled(db, &walked.seen().unfollowed);
        let Some(settlement) = collection.prepare_settlement(&record_key, &record, self.seals_of(objects).await?).await? else {
            return Ok(None);
        };
        if self.lost_since(walked.seen(), settlement.seals(), claims).await? {
            return Ok(None);
        }
        Self::settled_record(db, &record_key, settlement, recorded, walked, &added).map(Some)
    }

    fn settled_record<'r>(
        db: Uuid, record_key: &ObjectKey, settlement: RetirementSettlement<'r>, recorded: &BTreeSet<RetiredObject>,
        walked: Walked<super::erasure::Replaced, Anomaly>, added: &BTreeSet<&ObjectKey>,
    ) -> Result<Retiring<'r>> {
        let record_database = rtdb_reclaim_ledger::collection::CollectionKey::parse(record_key, db)?.database();
        let seals = settlement.seals().to_vec();
        Retiring::of(db, record_database, Some(settlement), recorded, seals, walked, added)
    }

    async fn settle_final_retirement(
        &self, family: &mut Reachability<'_>, db: Uuid,
        record: &FinalRetirement,
    ) -> Result<Collected> {
        let store = self.storage.store().as_ref();
        let collection = CollectionRecords::new(store);
        let claims = collection.claims(db).await?;
        let recorded = &record.retired;
        if recorded.is_empty() { return Ok(Collected::default()); }
        let walked = super::erasure::retirement_successors(store, self.storage.units(), record.retired_keys(), &claims, &|_| None).await?;
        self.report_unsettled(db, &walked.seen().unfollowed);
        let seals = self.seals_of(&walked.seen().objects).await?;
        if self.lost_since(walked.seen(), &seals, &claims).await? { return Ok(Collected { pending: 1, ..Collected::default() }); }
        let retiring = Retiring::of(db, record.database, None, recorded, seals, walked, &BTreeSet::new())?;
        self.settle_retired_objects(family, db, vec![retiring], &claims).await
    }

    /// Whether `db` was lost and what was lost with it is not on record yet. Until then no object of it goes, so that whoever
    /// placed a pin on it is told before the last copy of what the pin named is gone.
    async fn awaits_lost_cut(&self, db: Uuid) -> Result<bool> {
        let records = CollectionRecords::new(self.storage.store().as_ref());
        match records.stored_ending(db).await? {
            Some(ended) => records.awaits_lost_cut(&ended).await,
            None => Ok(false),
        }
    }

    /// Settles the recorded objects of `records` and their sealed successors against current family reachability. No two of
    /// the records name one object. `pending` counts the records of which something stays.
    ///
    /// Every name is probed first. One reading of the claims and of the family then follows all the probes, so it serves
    /// each of these names, and [`RetirementProbe::close_after`] refuses evidence that is older than its probe.
    async fn settle_retired_objects(
        &self, family: &mut Reachability<'_>, db: Uuid, mut records: Vec<Retiring<'_>>, claims: &BTreeMap<ObjectKey, Vec<Claim>>,
    ) -> Result<Collected> {
        let store = self.storage.store().as_ref();
        let mut settling = Vec::with_capacity(records.len());
        for Retiring { settlement, objects, seals, links, unfollowed, whole } in &mut records {
            let mut originals = retirement_seals::Originals::of(links, unfollowed);
            let (probed, left) = Self::probe_retired(store, objects, whole, settlement, &mut originals, claims).await?;
            settling.push(Settling { settlement: settlement.take(), originals, seals, probed, left });
        }
        let probed = settling.iter().any(|record| !record.probed.is_empty());
        let mut after = self.read_after_probes(family, db, probed).await?;
        let mut collected = Collected::default();
        for record in settling {
            let (deleted, left) = self.settle_probed(family, db, record, after.as_mut(), claims).await?;
            collected.deleted += deleted;
            collected.pending += usize::from(left);
        }
        Ok(collected)
    }

    /// Probes each of `objects` that nothing keeps yet, and answers the probes and whether something stays.
    async fn probe_retired(
        store: &UnitStore, objects: &mut Vec<ObjectKey>, whole: &bool, settlement: &Option<RetirementSettlement<'_>>,
        originals: &mut retirement_seals::Originals<'_>, claims: &BTreeMap<ObjectKey, Vec<Claim>>,
    ) -> Result<(Vec<(ObjectKey, RetirementProbe)>, bool)> {
        let mut left = !*whole;
        let mut probed = Vec::with_capacity(objects.len());
        for key in std::mem::take(objects) {
            // Closing this name would record a removal that says nothing is left behind it.
            if originals.leads_to_unfollowed(&key) {
                left = true;
                continue;
            }
            if Self::initial_claim_waits(settlement.is_some(), claims.get(&key)) {
                originals.replacement_waits(&key);
                left = true;
                continue;
            }
            let probe = RetirementProbe::begin(store, &key).await?;
            probed.push((key, probe));
        }
        Ok((probed, left))
    }

    fn initial_claim_waits(recorded: bool, claims: Option<&Vec<Claim>>) -> bool {
        let leased = claims.is_some_and(|claims| claims.iter().any(leased_swap_claim));
        collection_w50_step::initial_hold(claims.is_some(), recorded, leased)
    }

    /// Reads the claims and the family once, for every name that was `probed` before it. Without a probe nothing asks for them.
    async fn read_after_probes(&self, family: &mut Reachability<'_>, db: Uuid, probed: bool) -> Result<Option<AfterProbes>> {
        let store = self.storage.store().as_ref();
        let mut after = None;
        if probed {
            let current = CollectionRecords::new(store).claims_listing(db).await?;
            family.refresh(db).await?;
            after = Some(AfterProbes { claims: current, withdrawn: self.withdrawn_roots(family, db).await? });
        }
        Ok(after)
    }

    /// Decides over each probed object of one record by what was read after the probes, deletes those that go, and answers
    /// how many went and whether something stays.
    async fn settle_probed(
        &self, family: &mut Reachability<'_>, db: Uuid, record: Settling<'_, '_>, after: Option<&mut AfterProbes>,
        claims: &BTreeMap<ObjectKey, Vec<Claim>>,
    ) -> Result<(usize, bool)> {
        let Settling { mut settlement, mut originals, seals, probed, mut left } = record;
        let at = settlement.as_ref().map(RetirementSettlement::at);
        let seals_by_key = SealIndex::of(seals);
        let lease_scope = match at {
            Some(at) => LeaseScope::RetirementAt { at },
            None => LeaseScope::Unbounded,
        };
        let mut batch = RetirementBatch::new(db);
        let mut deleted = BTreeSet::new();
        if let Some(after) = after {
            let decided = self.decide_probes(family, db, at, after, probed, claims, &mut originals, &mut left).await?;
            let mut work = ProbeWork { claims, seals_by_key: &seals_by_key, batch: &mut batch, deleted: &mut deleted, lease_scope };
            left |= self.remove_decided(family, &mut settlement, &mut originals, decided, &mut work).await?;
        }
        self.finish_probes(family, db, settlement, seals, lease_scope, batch, deleted, left).await
    }

    async fn decide_probes(
        &self, family: &mut Reachability<'_>, db: Uuid, at: Option<u64>, after: &mut AfterProbes,
        probed: Vec<(ObjectKey, RetirementProbe)>, claims: &BTreeMap<ObjectKey, Vec<Claim>>,
        originals: &mut retirement_seals::Originals<'_>, left: &mut bool,
    ) -> Result<Vec<DecidedProbe>> {
        let readers = Self::probe_readers(db, at);
        let AfterProbes { claims: current_claims, withdrawn } = after;
        // Ordinary settlement leaves outstanding uploads to collect_orphans,
        // which checks replay coverage, writer epochs and active erase jobs.
        let no_claims = current_claims.with(Claims::default());
        let mut decided = Vec::new();
        for (key, probe) in probed {
            if Self::probe_claim_waits(at.is_some(), current_claims.get(&key), claims.get(&key)) {
                originals.replacement_waits(&key);
                *left = true;
                continue;
            }
            let decision = self.decide_probe(family, db, &key, at, &no_claims, readers, withdrawn).await?;
            if !Self::apply_probe(decision, key, probe, originals, left, &mut decided) { break; }
        }
        Ok(decided)
    }

    fn probe_readers(db: Uuid, at: Option<u64>) -> ReachReaders {
        // Only final disposal has withdrawn the owner's own registration.
        if at.is_some() { ReachReaders::Any } else { ReachReaders::OtherThan(db) }
    }

    fn apply_probe(
        decision: ProbeDecision, key: ObjectKey, probe: RetirementProbe, originals: &mut retirement_seals::Originals<'_>,
        left: &mut bool, decided: &mut Vec<DecidedProbe>,
    ) -> bool {
        match decision {
            ProbeDecision::Remove(unneeded) => decided.push((key, probe, unneeded)),
            ProbeDecision::Wait => { originals.replacement_waits(&key); *left = true; }
            ProbeDecision::Transferred { keeps_record } => *left |= keeps_record,
            ProbeDecision::Stop => { *left = true; return false; }
        }
        true
    }

    fn probe_claim_waits(recorded: bool, current: Option<&Vec<Claim>>, prior: Option<&Vec<Claim>>) -> bool {
        current.is_some_and(|current| collection_w50_step::claim_waits(
            recorded, current.iter().any(leased_swap_claim),
            current.iter().any(|claim| !prior.is_some_and(|prior| prior.contains(claim))),
        ))
    }

    async fn decide_probe(
        &self, family: &mut Reachability<'_>, db: Uuid, key: &ObjectKey, at: Option<u64>, no_claims: &Listing<Claims>,
        readers: ReachReaders, withdrawn: &mut WithdrawnRoots,
    ) -> Result<ProbeDecision> {
        Ok(match family.decide(db, key, at, no_claims, false, readers).await? {
            RemovalDecision::Delete(unneeded) => self.probe_delete(family, db, key, withdrawn, unneeded).await?,
            RemovalDecision::Keep(KeepReason::LiveClaim) => ProbeDecision::Wait,
            RemovalDecision::Keep(KeepReason::UnsettledRetirement | KeepReason::UnknownCoverage) => ProbeDecision::Stop,
            RemovalDecision::Keep(KeepReason::ReachableBy(reader)) => {
                let own_page = key.as_str().starts_with(page_directory(database_id(db))?.as_str());
                ProbeDecision::Transferred { keeps_record: collection_w50_step::transfer_keeps_record(at.is_some(), reader == db, own_page) }
            }
        })
    }

    async fn probe_delete(
        &self, family: &mut Reachability<'_>, db: Uuid, key: &ObjectKey, withdrawn: &mut WithdrawnRoots,
        unneeded: rtdb_reclaim::Unneeded,
    ) -> Result<ProbeDecision> {
        if withdrawn.hold(&family.probes, key).await { return Ok(ProbeDecision::Wait); }
        if !self.outlives_points(family, db, key).await? { return Ok(ProbeDecision::Wait); }
        Ok(ProbeDecision::Remove(unneeded.earliest(withdrawn.since)))
    }

    async fn remove_decided(
        &self, family: &mut Reachability<'_>, settlement: &mut Option<RetirementSettlement<'_>>,
        originals: &mut retirement_seals::Originals<'_>, decided: Vec<DecidedProbe>, work: &mut ProbeWork<'_, '_>,
    ) -> Result<bool> {
        match settlement.as_mut() {
            Some(revision) => self.reserve_decided(revision, decided, work).await,
            None => self.remove_final(family, originals, decided, work).await,
        }
    }

    async fn reserve_decided(
        &self, revision: &mut RetirementSettlement<'_>, decided: Vec<DecidedProbe>, work: &mut ProbeWork<'_, '_>,
    ) -> Result<bool> {
        if decided.is_empty() { return Ok(false); }
        self.prepare_probe_leases(&decided, work).await?;
        let keys: Vec<ObjectKey> = decided.iter().map(|(key, ..)| key.clone()).collect();
        // A republish can add any of these keys or extend the set of seals.
        if !revision.reserve_objects(&keys).await? {
            return Ok(true);
        }
        self.remove_reserved(decided, work).await
    }

    async fn prepare_probe_leases(&self, decided: &[DecidedProbe], work: &mut ProbeWork<'_, '_>) -> Result<()> {
        if decided.iter().any(|(key, ..)| work.seals_by_key.contains_key(key)) {
            work.batch.leases.prepare(self, &[work.lease_scope]).await?;
        }
        Ok(())
    }

    async fn remove_reserved(&self, decided: Vec<DecidedProbe>, work: &mut ProbeWork<'_, '_>) -> Result<bool> {
        let store = self.storage.store().as_ref();
        let mut left = false;
        let (seals_by_key, claims) = (work.seals_by_key, work.claims);
        for (key, probe, unneeded) in decided {
            if !probe.close_after(store, unneeded).await? {
                left = true;
                continue;
            }
            let gone = self.retire_reserved(&key, seals_by_key.get(&key).copied()).await?;
            if let Some(claims_of_key) = claims.get(&key) {
                work.batch.releases.push(Release::Deleted(gone, claims_of_key));
            }
            work.deleted.insert(key);
        }
        Ok(left)
    }

    async fn retire_reserved(&self, key: &ObjectKey, seal: Option<UnitSeal>) -> Result<Retired> {
        let same = self.seal_of(key).await?.map(|current| Some(current) == seal);
        if collection_step::competes(same) {
            return Err(StorageError::ConflictingObject(key.to_string()).into());
        }
        Ok(self.storage.object_retirement().retire(self.storage.store().as_ref(), key).await?)
    }

    async fn remove_final(
        &self, family: &mut Reachability<'_>, originals: &mut retirement_seals::Originals<'_>,
        decided: Vec<DecidedProbe>, work: &mut ProbeWork<'_, '_>,
    ) -> Result<bool> {
        let store = self.storage.store().as_ref();
        let mut left = false;
        for (key, probe, unneeded) in decided {
            // Final retirement carries no seals, so the keyring of an original is the one record of a replacement
            // that waits. The original stays until the replacement goes. A crash between the two leaves both.
            if originals.holds(&key) {
                left = true;
                continue;
            }
            // Settle before losing the stored header.
            if !probe.close_after(store, unneeded).await? {
                originals.replacement_waits(&key);
                left = true;
                continue;
            }
            self.delete_final(family, key, work).await?;
        }
        Ok(left)
    }

    async fn delete_final(&self, family: &mut Reachability<'_>, key: ObjectKey, work: &mut ProbeWork<'_, '_>) -> Result<()> {
        let (seals_by_key, claims, lease_scope) = (work.seals_by_key, work.claims, work.lease_scope);
        let batch = &mut *work.batch;
        let gone = self.puncture_then_delete(
            family, batch, &key, self.seal_of(&key).await?.or(seals_by_key.get(&key).copied()), &[lease_scope], None,
        ).await?;
        if let Some(claims_of_key) = claims.get(&key) {
            batch.orphan(Release::Deleted(gone, claims_of_key), &[lease_scope]);
        }
        work.deleted.insert(key);
        Ok(())
    }

    async fn finish_probes(
        &self, family: &mut Reachability<'_>, db: Uuid, settlement: Option<RetirementSettlement<'_>>,
        seals: &[(ObjectKey, UnitSeal)], lease_scope: LeaseScope, mut batch: RetirementBatch<'_>,
        deleted: BTreeSet<ObjectKey>, mut left: bool,
    ) -> Result<(usize, bool)> {
        // A replay can have only the recorded seals left. It still owes every unshared puncture.
        if settlement.is_some() {
            self.queue_punctures(family, db, seals, &deleted, lease_scope, &mut batch).await?;
        }
        self.puncture_retired(family, batch).await?;
        if let Some(settlement) = settlement && !left {
            left = !settlement.finish().await?;
        }
        Ok((deleted.len(), left))
    }

    async fn queue_punctures(
        &self, family: &mut Reachability<'_>, db: Uuid, seals: &[(ObjectKey, UnitSeal)], deleted: &BTreeSet<ObjectKey>,
        lease_scope: LeaseScope, batch: &mut RetirementBatch<'_>,
    ) -> Result<()> {
        let pending = seals.iter()
            .filter(|(key, _)| deleted.contains(key))
            .map(|(key, seal)| (key.clone(), Some(*seal))).collect();
        for (key, seal) in self.unshared(family, db, pending).await? {
            if let Some(seal) = seal {
                batch.ring(seal.ring(), &[lease_scope]).objects.insert(key, Puncture::Recorded(seal));
            }
        }
        Ok(())
    }

    async fn verify_swap_claim_exclusive(
        &self, claim: &ClaimName, owners: &Listing<BTreeMap<&ObjectKey, SwapOwners>>,
    ) -> Result<Listing<bool>> {
        let key = &claim.object;
        let (has_owners, all_owned) = Self::swap_owners(claim, owners.get(key));
        let seal_conflicts = collection_step::competes(self.seal_of(key).await?.map(|seal| Some(seal.ring()) == claim.ring));
        if matches!(ring_step::judge_swap_exclusive(has_owners, all_owned, seal_conflicts), ring_step::SwapDiscardCheck::Conflict) {
            return Err(StorageError::ConflictingObject(key.to_string()).into());
        }
        Ok(owners.with(true))
    }

    fn swap_owners(claim: &ClaimName, owners: Option<&SwapOwners>) -> (bool, bool) {
        match owners {
            None | Some(SwapOwners::Missing) => (false, false),
            Some(SwapOwners::Owned(ring)) => (true, *ring == claim.ring),
            Some(SwapOwners::Contested) => (true, false),
        }
    }

    async fn reserve_one_swap_claim(
        &self, issuer: Uuid, (claim, probe): (&ClaimName, RetirementProbe), owners: &Listing<BTreeMap<&ObjectKey, SwapOwners>>,
    ) -> Result<()> {
        let store = self.storage.store().as_ref();
        let key = &claim.object;
        let alone = self.verify_swap_claim_exclusive(claim, owners).await?;
        let mut family = Reachability::of(self, issuer).await?;
        let closed = match family.erase_reader(issuer, key).await? {
            Reader::Found(_) => false,
            Reader::Absent(absent) => match decide_swap_discard(issuer, key, &alone, absent) {
                Some(unneeded) => probe.close_after(store, unneeded).await?,
                None => false,
            },
        };
        if !closed {
            return Err(Anomaly::from_code(rtdb_unit_store::retirement::OBJECT_HELD, format!("Swap upload {key} is still protected")));
        }
        Ok(())
    }

    /// The whole listing starts after the last admission sample in this batch.
    /// Each close still compares its own revision and requires its own seal and reader checks.
    async fn reserve_swap_batch(
        &self, issuer: Uuid, claims: &DiscardClaims<'_>, probed: &mut Vec<(&ClaimName, RetirementProbe)>,
    ) -> Result<()> {
        if !collection_w50_step::needs_swap_listing(probed.len()) { return Ok(()); }
        let candidates: BTreeMap<_, _> = probed.iter().map(|&(claim, _)| (&claim.object, SwapOwners::Missing)).collect();
        let records = CollectionRecords::new(self.storage.store().as_ref());
        let owners = records.fold_claim_names(issuer, candidates, |owners, owner, _| {
            if let Some(state) = owners.get_mut(&owner.object) { state.note(claims, &owner); }
        }).await?;
        for sample in probed.drain(..) {
            self.reserve_one_swap_claim(issuer, sample, &owners).await?;
        }
        Ok(())
    }

    async fn discarded_rings_after(&self, issuer: Uuid, claims: &DiscardClaims<'_>) -> Result<DiscardedRings> {
        let records = CollectionRecords::new(self.storage.store().as_ref());
        let asked: BTreeMap<_, _> = claims.by_ring.chunk_by(|a, b| a.ring == b.ring)
            .filter_map(|group| group.first()?.ring).map(|ring| (ring, false)).collect();
        let listed = records.fold_claim_names(issuer, asked, |others, owner, _| {
            if let Some(ring) = owner.ring && let Some(found) = others.get_mut(&ring) {
                *found = *found || !claims.owns(&owner);
            }
        }).await?;
        Ok(DiscardedRings(listed))
    }

    /// A failed swap owns only the exact attempt's unshared uploads.
    /// Sample before reading claim ownership and successor reach, then close
    /// before touching any ring. An unanswered upload keeps its claim until its keyring opens it no more.
    /// Answers what the last list of the issuer's claims says of the keyrings: the discard ends `claims` and no other.
    pub(super) async fn reserve_swap_discard(&self, issuer: Uuid, claims: &DiscardClaims<'_>) -> Result<DiscardedRings> {
        let mut seen = BTreeSet::new();
        let mut probed = Vec::new();
        for claim in claims.original {
            // A renewed upload has a claim for each end. All of them go, or none.
            if !seen.insert(&claim.object) { continue; }
            let probe = RetirementProbe::begin(self.storage.store().as_ref(), &claim.object).await?;
            probed.push((claim, probe));
            if probed.len() == PROBED_TOGETHER {
                self.reserve_swap_batch(issuer, claims, &mut probed).await?;
            }
        }
        drop(seen);
        self.reserve_swap_batch(issuer, claims, &mut probed).await?;
        drop(probed);
        self.discarded_rings_after(issuer, claims).await
    }

    /// Whether a unit that the walk found in the store is in none of `seals`, which were read after it. The store lost it in
    /// between. Its removal would leave its key, so nothing goes, and the walk of the next pass says what it can of it.
    async fn lost_since(
        &self, walked: &super::erasure::Replaced, seals: &[(ObjectKey, UnitSeal)], claims: &BTreeMap<ObjectKey, Vec<Claim>>,
    ) -> Result<bool> {
        let sealed = SealIndex::of(seals);
        let unfollowed = WalkNames::of(&walked.unfollowed);
        for key in &walked.objects {
            if !ring_step::lost_since_requires_probe(
                rtdb_unit_contract::unit_name::is_unit(key), sealed.contains_key(key), claims.contains_key(key), unfollowed.contains(key),
            ) { continue; }
            if !super::erasure::removal_began(self.storage.store().as_ref(), key).await? { return Ok(true); }
        }
        Ok(false)
    }

    /// The seals of those of `keys` stored and sealed under a keyring, for a caller that knows the damaged ones already.
    async fn seals_of(&self, keys: &[ObjectKey]) -> Result<Vec<(ObjectKey, UnitSeal)>> {
        let mut seals = Vec::new();
        for key in keys {
            if let HeaderSeal::Sealed(seal) = self.record_seal(key).await? { seals.push((key.clone(), seal)); }
        }
        Ok(seals)
    }

    /// The seals of those of `keys` stored and sealed under a keyring, and those of `keys` whose stored header does not
    /// decode. No pass deletes one of these, because nothing says which keyring entry to puncture.
    async fn read_seals<'a>(
        &self, keys: impl Iterator<Item = &'a ObjectKey> + Send,
    ) -> Result<(BTreeMap<&'a ObjectKey, UnitSeal>, BTreeSet<&'a ObjectKey>)> {
        let (mut seals, mut damaged) = (BTreeMap::new(), BTreeSet::new());
        for key in keys {
            match self.record_seal(key).await? {
                HeaderSeal::Sealed(seal) => { seals.insert(key, seal); }
                HeaderSeal::MissingOrPlain => {}
                HeaderSeal::Damaged => { damaged.insert(key); }
            }
        }
        Ok((seals, damaged))
    }

    async fn record_seal(&self, key: &ObjectKey) -> Result<HeaderSeal> {
        match self.seal_of(key).await {
            Ok(Some(seal)) => Ok(HeaderSeal::Sealed(seal)),
            Ok(None) => Ok(HeaderSeal::MissingOrPlain),
            Err(error) if is_damaged(&error) => Ok(HeaderSeal::Damaged),
            Err(error) => Err(error),
        }
    }

    /// Tells an operator of each of `objects`, which this pass had to delete and could not.
    fn report_unsettled<'o>(&self, database: Uuid, objects: impl IntoIterator<Item = &'o ObjectKey>) {
        for object in objects {
            super::erasure::ErasureIncident::ObjectUnsettled { database, object: object.clone() }.raise(self.storage.incidents());
        }
    }

    /// The seal of `key` while it is stored, read before the collector deletes it: `None` for an object sealed under
    /// no keyring, or one already gone.
    async fn seal_of(&self, key: &ObjectKey) -> Result<Option<UnitSeal>> {
        if !rtdb_unit_contract::unit_name::is_unit(key) {
            return Ok(None);
        }
        match self.storage.units().seal_of(key).await {
            Ok(seal) => Ok(Some(seal)),
            Err(StorageError::MissingObject(_)) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    fn sealed_rooted_objects(rooted: &[(&Rooted, Option<UnitSeal>, &[Claim])]) -> Result<Vec<(ObjectKey, UnitSeal)>> {
        Self::require_rooted_seals(rooted)?;
        Ok(rooted.iter()
            .filter(|(_, seal, claims)| ring_step::include_sealed_root(!claims.is_empty(), seal.is_some()))
            .filter_map(|(held, seal, _)| seal.map(|seal| (held.object().clone(), seal)))
            .collect())
    }

    fn require_rooted_seals(rooted: &[(&Rooted, Option<UnitSeal>, &[Claim])]) -> Result<()> {
        if let Some((held, _, _)) = rooted.iter().find(|(held, seal, claims)| {
            ring_step::missing_rooted_seal(seal.is_none(), rtdb_unit_contract::unit_name::is_unit(held.object()), claims.iter().any(|claim| claim.ring.is_some()))
        }) {
            return Err(StorageError::MissingObject(held.object().to_string()).into());
        }
        Ok(())
    }

    /// Reassert the stored seal's ownership before releasing any rooted claim.
    /// This also covers original uploads whose publisher died before naming them.
    /// A claim that names another keyring than the seal stays: its upload may still arrive once the name is free again.
    /// [`Self::puncture_retired`] releases it as [`Release::Beaten`] once its upload lease lapsed or its writer ended.
    async fn release_rooted(
        &self, collection: &CollectionRecords<'_>, db: Uuid, rooted: &[(&Rooted, Option<UnitSeal>, &[Claim])],
    ) -> Result<()> {
        for (held, _, claims) in rooted { require_claims_of(held.object(), claims)?; }
        self.cover_rooted(rooted).await?;
        for (_, seal, claims) in rooted {
            let (answered, _) = by_seal(*seal, claims);
            if !answered.is_empty() {
                collection.release_claims(db, &answered).await?;
            }
        }
        Ok(())
    }

    async fn cover_rooted(&self, rooted: &[(&Rooted, Option<UnitSeal>, &[Claim])]) -> Result<()> {
        let sealed = Self::sealed_rooted_objects(rooted)?;
        if !sealed.is_empty() {
            self.storage.units().keys().cover(&sealed).await?;
        }
        Ok(())
    }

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
            if let Some(seal) = seal
                && self.shared_name(family, db, &key, seal, &mut names).await?
            {
                continue;
            }
            kept.push((key, seal));
        }
        Ok(kept)
    }

    async fn shared_name(
        &self, family: &mut Reachability<'_>, db: Uuid, key: &ObjectKey, seal: UnitSeal,
        names: &mut BTreeMap<KeyringId, Option<BTreeMap<u32, String>>>,
    ) -> Result<bool> {
        let Some(named) = self.other_name(key, seal, names).await? else { return Ok(false) };
        family.refresh(db).await?;
        if family.reader(db, &named, ReachReaders::Any).await?.is_none() { return Ok(false); }
        tracing::warn!(metric = "rtdb_collection_shared_puncture_skipped", %db, object = %key, named = %named,
            "A deleted object's keyring entry names an object a current root reaches; it is not punctured");
        Ok(true)
    }

    async fn other_name(
        &self, key: &ObjectKey, seal: UnitSeal, names: &mut BTreeMap<KeyringId, Option<BTreeMap<u32, String>>>,
    ) -> Result<Option<ObjectKey>> {
        let ring = seal.ring();
        let recorded = match names.entry(ring) {
            std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::btree_map::Entry::Vacant(entry) => entry.insert(self.storage.units().keys().named_objects(ring).await?),
        };
        let named = recorded.as_ref().and_then(|named| named.get(&u32::from(seal.object)))
            .filter(|named| named.as_str() != key.as_str()).cloned();
        Ok(named.map(ObjectKey::new).transpose()?)
    }

    /// Whether a root, a fork or a recovery point of the family of `db` needs `object`, which the store does not hold. An operator
    /// is told of it where one does. A look that fails is an error, so the keyring stays and the next pass asks again.
    async fn needs_lost(&self, family: &mut Reachability<'_>, db: Uuid, object: &ObjectKey) -> Result<Look> {
        let recovery_point = match family.erase_reader(db, object).await? {
            Reader::Found(_) => false,
            Reader::Absent(_) => if self.outlives_points(family, db, object).await? { return Ok(Look::Absent) } else { true },
        };
        super::erasure::ErasureIncident::LostObjectNeeded { database: db, object: object.clone(), recovery_point }
            .raise(self.storage.incidents());
        Ok(Look::Found)
    }

    /// The only exit to destructive claim release. A live tag alone cannot keep renewing a lease.
    async fn puncture_retired(&self, family: &mut Reachability<'_>, batch: RetirementBatch<'_>) -> Result<BTreeSet<KeyringId>> {
        let RetirementBatch { mut leases, rings, releases } = batch;
        let db = leases.db;
        let mut result = RingResult::default();
        let mut late = Self::released_names(&releases);
        let (other_rings, claims_answered) = self.other_ring_claims(db, &releases, rings.is_empty()).await?;
        for (ring, work) in rings {
            self.retire_ring(family, &mut leases, ring, work, late.remove(&ring).unwrap_or_default(),
                other_rings.contains(&ring), claims_answered, &mut result).await?;
        }
        leases.finish(self).await?;
        self.release_retired(db, releases, &result).await?;
        Ok(result.retired)
    }

    fn released_names(releases: &[Release<'_>]) -> BTreeMap<KeyringId, BTreeSet<ObjectKey>> {
        let mut late = BTreeMap::<KeyringId, BTreeSet<ObjectKey>>::new();
        for release in releases {
            let names = release.claims().iter().filter_map(|claim| Some((claim.ring?, &claim.object)));
            for (ring, object) in distinct_claim_values(names) {
                late.entry(ring).or_default().insert(object.clone());
            }
        }
        late
    }

    async fn other_ring_claims(&self, db: Uuid, releases: &[Release<'_>], empty: bool) -> Result<(BTreeSet<KeyringId>, Observed)> {
        let releasing_claims: BTreeSet<&ObjectKey> = if empty {
            BTreeSet::new()
        } else {
            releases.iter().flat_map(Release::claims).map(Claim::key).collect()
        };
        let store = self.storage.store().as_ref();
        let collection = CollectionRecords::new(store);
        // Read claims before names: a rooted uploader covers its units before releasing
        // its claim. Reading in reverse order can miss both halves of that handover.
        let (other_rings, claims_answered): (BTreeSet<_>, _) = if empty {
            (BTreeSet::new(), Observed::now())
        } else {
            let claims = collection.claims_listing(db).await?;
            let answered = claims.answered();
            (claims.into_value().into_values().flatten()
                .filter(|claim| !releasing_claims.contains(claim.key()))
                .filter_map(|claim| claim.ring).collect(), answered)
        };
        Ok((other_rings, claims_answered))
    }

    async fn retire_ring(
        &self, family: &mut Reachability<'_>, leases: &mut RetirementLeases, ring: KeyringId, work: RingWork,
        mut late: BTreeSet<ObjectKey>, has_other_claims: bool, claims_answered: Observed, result: &mut RingResult,
    ) -> Result<()> {
        let keys = self.storage.units().keys();
        let RingWork { scopes, objects } = work;
        let scopes: Vec<_> = scopes.into_iter().collect();
        let recorded = self.puncture_ring(leases, ring, &scopes, objects, &mut result.unopened).await?;
        late.retain(|object| !result.unopened.contains(&(ring, object.clone())));
        // Sample after our own punctures. A concurrent adoption must either
        // appear here or invalidate this exact revision before retirement.
        let Some(inventory) = keys.inventory(ring).await? else {
            leases.prepare(self, &scopes).await?;
            result.retired.insert(ring);
            return Ok(());
        };
        let action = ring_step::inventory_step(inventory.names().is_some(), recorded, has_other_claims, late.len());
        self.apply_inventory(action, family, leases, ring, &scopes, late, claims_answered, inventory, result).await
    }

    async fn apply_inventory(
        &self, action: ring_step::InventoryAction, family: &mut Reachability<'_>, leases: &mut RetirementLeases,
        ring: KeyringId, scopes: &[LeaseScope], late: BTreeSet<ObjectKey>, claims_answered: Observed,
        inventory: rtdb_keys::keyrings::RingInventory<'_>, result: &mut RingResult,
    ) -> Result<()> {
        let keys = self.storage.units().keys();
        match action {
            ring_step::InventoryAction::Missing => Err(StorageError::UnitKeyMissing {
                key: format!("keyring {}", rtdb_reclaim_ledger::collection::hex(&ring.keyring)),
            }.into()),
            ring_step::InventoryAction::Keep => Ok(()),
            ring_step::InventoryAction::WithdrawNamed => {
                leases.prepare(self, scopes).await?;
                let gone = keys.withdraw(ring, &late, Unnamed::Kept).await?;
                result.unopened.extend(gone.into_iter().map(|object| (ring, object)));
                Ok(())
            }
            ring_step::InventoryAction::Judge => {
                self.judge_inventory(family, leases, ring, scopes, late, claims_answered, inventory, result).await
            }
        }
    }

    async fn puncture_ring(
        &self, leases: &mut RetirementLeases, ring: KeyringId, scopes: &[LeaseScope], objects: BTreeMap<ObjectKey, Puncture>,
        unopened: &mut BTreeSet<(KeyringId, ObjectKey)>,
    ) -> Result<bool> {
        let mut recorded = false;
        for (key, puncture) in objects {
            if let Puncture::Recorded(seal) = puncture {
                recorded = true;
                leases.prepare(self, scopes).await?;
                match self.storage.units().puncture_object(&key, seal).await {
                    Ok(()) | Err(StorageError::KeyPunctured { .. }) => {}
                    Err(error) => return Err(error.into()),
                }
            }
            unopened.insert((ring, key));
        }
        Ok(recorded)
    }

    async fn inventory_evidence(
        &self, family: &mut Reachability<'_>, db: Uuid, inventory: &rtdb_keys::keyrings::RingInventory<'_>,
    ) -> Result<BTreeMap<String, NameEvidence>> {
        let mut shown = BTreeMap::new();
        for name in inventory.names().into_iter().flatten() {
            let object = ObjectKey::new(name)?;
            let evidence = self.name_evidence(family, db, &object, inventory.opens(name)).await?;
            shown.insert(name.clone(), evidence);
            if evidence != NameEvidence::Missing { break; }
        }
        Ok(shown)
    }

    async fn name_evidence(
        &self, family: &mut Reachability<'_>, db: Uuid, object: &ObjectKey, opens: bool,
    ) -> Result<NameEvidence> {
        let stored = self.inventory_presence(object).await?;
        // The store can lose an object that a root still names, and a copy of it can be put back.
        let needed = if ring_step::probe_lost_name(stored == Look::Absent, opens) { self.needs_lost(family, db, object).await? } else { Look::NotKnown };
        // An upload under a name that the keyring has does not change its revision, so the name must be closed.
        let closed = needed == Look::Absent && self.storage.units().name_is_closed(object).await?;
        Ok(NameEvidence::judge(stored, opens, needed, closed))
    }

    async fn inventory_presence(&self, object: &ObjectKey) -> Result<Look> {
        Ok(match self.storage.store().head_fresh(object).await {
            Err(StorageError::MissingObject(_)) => Look::Absent,
            // A damaged object is stored all the same.
            Ok(_) | Err(StorageError::InvalidRange { .. } | StorageError::CorruptUnit { .. }) => Look::Found,
            Err(error) => return Err(error.into()),
        })
    }

    async fn judge_inventory(
        &self, family: &mut Reachability<'_>, leases: &mut RetirementLeases, ring: KeyringId, scopes: &[LeaseScope],
        late: BTreeSet<ObjectKey>, claims_answered: Observed, inventory: rtdb_keys::keyrings::RingInventory<'_>, result: &mut RingResult,
    ) -> Result<()> {
        let keys = self.storage.units().keys();
        let RingResult { retired, unopened } = result;
        let shown = self.inventory_evidence(family, leases.db, &inventory).await?;
        match inventory.condemn(RingClaims::read(false, claims_answered), &shown) {
            Ok(condemned) => {
                leases.prepare(self, scopes).await?;
                condemned.retire().await?;
                require_regional_collection(ring, KeyringCollection::UploadClaim, keys.settle(ring).await?)?;
                retired.insert(ring);
            }
            Err(KeptRing { kept: RingKept::Stored(_) | RingKept::Needed(_) | RingKept::Open(_), .. }) => if !late.is_empty() {
                // The keyring stays for the objects that it names. Every claimed upload under it is settled, and the ledger's
                // units, which make no claim, have keyrings of their own. So nothing reads an ordinal without a name.
                leases.prepare(self, scopes).await?;
                let gone = keys.withdraw(ring, &late, Unnamed::Withdrawn).await?;
                unopened.extend(gone.into_iter().map(|object| (ring, object)));
            },
            Err(kept) => return Err(kept.refusal().into()),
        }
        Ok(())
    }

    async fn release_retired(&self, db: Uuid, releases: Vec<Release<'_>>, result: &RingResult) -> Result<()> {
        let store = self.storage.store().as_ref();
        let collection = CollectionRecords::new(store);
        for release in releases {
            // X08-3: a late upload can still store its bytes, so a claim goes only once its keyring opens them no more.
            let settled = Self::settled_claims(release.claims(), result);
            if !self.confirm_release(&release, &settled).await? { continue; }
            collection.release_claims(db, &settled).await?;
        }
        Ok(())
    }

    fn settled_claims(claims: &[Claim], result: &RingResult) -> Vec<Claim> {
        let RingResult { retired, unopened } = result;
        claims.iter()
            .filter(|claim| claim.ring.is_none_or(|ring| {
                collection_w50_step::release_ring(retired.contains(&ring), unopened.contains(&(ring, claim.object.clone())))
            }))
            .cloned().collect()
    }

    async fn confirm_release(&self, release: &Release<'_>, settled: &[Claim]) -> Result<bool> {
        match release {
            Release::Deleted(gone, claims) => require_claims_of(gone.object(), claims)?,
            Release::Missing(claims) => return self.confirm_missing(claims, settled.len()).await,
            Release::Beaten(_) => {}
        }
        Ok(true)
    }

    async fn confirm_missing(&self, claims: &[Claim], settled: usize) -> Result<bool> {
        let ringed = claims.iter().any(|claim| claim.ring.is_some());
        if !collection_w50_step::release_missing(claims.len(), settled, ringed) { return Ok(false); }
        let Some(first) = claims.first() else { return Ok(false) };
        let gone = self.storage.object_retirement().retire(self.storage.store().as_ref(), &first.object).await?;
        require_claims_of(gone.object(), claims)?;
        Ok(true)
    }

    /// Deletes what `db` uploaded under a writer epoch that is fenced, and what its erase job uploaded and named, that no
    /// current root of the lineage reaches, keeping what a `Publish` beyond `db`'s newest root names. An object a root
    /// reaches loses its tag instead. A leased erase upload requires both expiry and closure, even after
    /// the issuer ends or the ledger entry leaves. Only the subsequent fresh reach walk can release it.
    /// Until the database ends, what a writer uploaded also waits for a published root that covers all it can hold
    /// ([`unrooted_uploads`]). `seen` is what the caller read of `db`, where it read it.
    /// Recheck candidate claims after sampling their physical admission revision.
    async fn collect_orphans(
        &self, family: &mut Reachability<'_>, db: Uuid, seen: Option<&SeenDatabase>,
    ) -> Result<Collected> {
        let store = self.storage.store().as_ref();
        let collection = CollectionRecords::new(store);
        // Sample the keeper lower bound strictly BEFORE listing upload claims, so that an erase job's lease at or below it
        // had lapsed before the listing began. A lapsed lease of a writer frees nothing: the writer can still send a record
        // that names the upload, until its epoch is fenced ([`rtdb_reclaim::WriterFence`]). The fence is read before the
        // claims are listed again below. A record names an object only under a `LogTail` claim made before the send, so
        // whatever was sent before the fence shows its claim there.
        let witnessed_lower = self.witnessed_lower(db).await;
        if rtdb_buggify::buggify!("erasure.collector.yield_before_orphans", 150_000) {
            rtdb_effects::yield_now().await;
        }
        let tags = ClaimsAfter::list(&collection, db, witnessed_lower).await?;
        family.refresh(db).await?;
        self.collect_listed(family, db, seen, tags).await
    }

    async fn collect_listed(
        &self, family: &mut Reachability<'_>, db: Uuid, seen: Option<&SeenDatabase>, tags: ClaimsAfter,
    ) -> Result<Collected> {
        let store = self.storage.store().as_ref();
        let collection = CollectionRecords::new(store);
        let witnessed_lower = tags.lower();
        let rooted_through = family.root_set.published.last().map(|root| root.0);
        let ended = family.disposed || collection.has_final_retirement(db).await?;
        let archive = rtdb_reclaim_ledger::seal_archive::Archive::new(store, self.storage.domain_name(), db, self.time.as_ref());
        let (expired, until) = Self::expired_archive(&archive, seen, &tags).await?;
        let covers = if ended { None } else { Some(self.root_cover(db, &family.root_set, &tags).await) };
        let revisit = covers.as_ref().and_then(|covers| self.tell_unrooted_uploads(db, covers, &tags))
            .into_iter().chain(until).min();
        let mut ended_claims = self.ended_uploads(family, &tags, &expired, ended, rooted_through, covers.as_ref()).await?;
        self.close_uploads(&mut ended_claims, witnessed_lower).await?;
        let mut pass = OrphanPass { batch: RetirementBatch::new(db), deleted: Vec::new(), pending: 0, first_error: None, withdrawn: None };
        let probed = self.probe_uploads(db, family.disposed, ended_claims, &expired, &mut pass.pending).await?;
        if probed.is_empty() { return Ok(Collected { deleted: 0, pending: pass.pending, revisit }); }
        self.recheck_uploads(family, db, probed, &mut pass, &expired, ended, witnessed_lower, rooted_through, covers.as_ref()).await?;
        self.finish_orphans(family, pass, &archive, &expired, revisit).await
    }

    async fn expired_archive(
        archive: &rtdb_reclaim_ledger::seal_archive::Archive<'_>, seen: Option<&SeenDatabase>, tags: &ClaimsAfter,
    ) -> Result<(BTreeSet<ObjectKey>, Option<Timestamp>)> {
        let archive_floor = archive_floor_bound(seen).unwrap_or(Lsn(0));
        let kept = archive.evidence_bound(archive_floor, tags.lower()).await?;
        let mut expired: BTreeSet<_> = archive.retired(kept.before).await?.into_iter().collect();
        expired.extend(tags.keys().filter(|key| archive.expired_upload(key, kept.before)).cloned());
        Ok((expired, kept.until))
    }

    async fn finish_orphans(
        &self, family: &mut Reachability<'_>, pass: OrphanPass<'_>, archive: &rtdb_reclaim_ledger::seal_archive::Archive<'_>,
        expired: &BTreeSet<ObjectKey>, revisit: Option<Timestamp>,
    ) -> Result<Collected> {
        let OrphanPass { deleted, batch, pending, first_error, .. } = pass;
        let count = deleted.len();
        self.puncture_retired(family, batch).await?;
        let retired = deleted.iter().filter(|key| expired.contains(*key)).collect();
        archive.forget_deleted(&retired).await?;
        if let Some(error) = first_error {
            return Err(error);
        }
        Ok(Collected { deleted: count, pending, revisit })
    }

    async fn ended_uploads<'a>(
        &self, family: &Reachability<'_>, tags: &'a ClaimsAfter, expired: &'a BTreeSet<ObjectKey>, ended: bool,
        rooted_through: Option<u64>, covers: Option<&unrooted_uploads::RootCover>,
    ) -> Result<BTreeMap<&'a ObjectKey, &'a [Claim]>> {
        let claims = self.project_claims(tags, rooted_through, covers).await?;
        let collectable = |claim: &ClaimEvidence| rtdb_reclaim::claim_collectable(claim, &family.root_set, &claims, ended);
        let mut ended_claims: BTreeMap<_, &[Claim]> = BTreeMap::new();
        Self::collectable_uploads(tags, &claims, collectable, &mut ended_claims)?;
        for key in expired {
            ended_claims.insert(key, tags.get(key).map_or(&[], Vec::as_slice));
        }
        Ok(ended_claims)
    }

    fn collectable_uploads<'a>(
        tags: &'a ClaimsAfter, claims: &Listing<Claims>, collectable: impl Fn(&ClaimEvidence) -> bool,
        ended_claims: &mut BTreeMap<&'a ObjectKey, &'a [Claim]>,
    ) -> Result<()> {
        for (key, listed) in tags.iter() {
            let evidence = claims.by_object.get(key).ok_or_else(|| Anomaly::from_code(rtdb_gc::errors::UNCERTIFIED_COVERAGE,
                format!("The listed claims of {key} have no evidence")))?;
            if evidence.iter().all(&collectable) { ended_claims.insert(key, listed.as_slice()); }
        }
        Ok(())
    }

    async fn close_uploads(
        &self, ended_claims: &mut BTreeMap<&ObjectKey, &[Claim]>, witnessed_lower: Option<rtdb_domain::lapse::WitnessedLower>,
    ) -> Result<()> {
        let store = self.storage.store().as_ref();
        // The lower bound precedes the intent listing. An unlisted registration
        // would need a later upper bound strictly below this already expired deadline.
        // Never allow ended, unlisted or archive-expired to bypass this check.
        let mut closed = BTreeMap::new();
        let progress = crate::progress::EraseProgressRecords::new(store, self.storage.domain_name());
        for claim in ended_claims.values().flat_map(|claims| claims.iter()) {
            self.close_upload(claim, &progress, witnessed_lower, &mut closed).await?;
        }
        ended_claims.retain(|_, claims| claims.iter().all(|claim| swap_claim_closed(claim, &closed)));
        Ok(())
    }

    fn closure_lower(expires: u64, witnessed_lower: Option<rtdb_domain::lapse::WitnessedLower>) -> Option<u64> {
        let lower = witnessed_lower.and_then(|time| u64::try_from(time.as_micros()).ok());
        collection_w50_step::closure_witness(expires, lower)
    }

    async fn close_upload(
        &self, claim: &Claim, progress: &crate::progress::EraseProgressRecords<'_>,
        witnessed_lower: Option<rtdb_domain::lapse::WitnessedLower>, closed: &mut BTreeMap<(Uuid, u64), u64>,
    ) -> Result<()> {
        let Claimant::EraseJob { issuer, position, expires } = claim.claimant else { return Ok(()) };
        if !collection_step::awaits_close(expires, closed.contains_key(&(issuer, position))) { return Ok(()); }
        let Some(lower) = Self::closure_lower(expires, witnessed_lower) else { return Ok(()) };
        let evidence = progress.evidence(issuer, position).await?;
        if evidence.close_swaps(self.storage.units(), lower).await? {
            closed.insert((issuer, position), lower);
        }
        Ok(())
    }

    async fn probe_uploads<'a>(
        &self, db: Uuid, disposed: bool, ended_claims: BTreeMap<&'a ObjectKey, &'a [Claim]>, expired: &BTreeSet<ObjectKey>,
        pending: &mut usize,
    ) -> Result<Vec<OrphanProbe<'a>>> {
        let store = self.storage.store().as_ref();
        let candidates: Vec<(&ObjectKey, &[Claim])> = ended_claims.into_iter()
            .filter(|(key, _)| collection_w50_step::probe_upload(expired.contains(*key), disposed,
                rtdb_reclaim_ledger::receipt_seals::owns(self.storage.domain_name(), db, key)))
            .collect();
        let mut probed = Vec::with_capacity(candidates.len());
        for (key, claims_of_key) in candidates {
            // No publication claims a name that is never closed, and only the end of its database permits its deletion.
            if !rtdb_unit_contract::unit_name::KeyFamily::of(key)?.requires_close() {
                tracing::warn!(database = %db, object = %key, "Keeping a claimed object whose name is never closed");
                *pending += 1;
                continue;
            }
            probed.push((key, claims_of_key, RetirementProbe::begin(store, key).await?));
        }
        Ok(probed)
    }

    async fn recheck_uploads<'a>(
        &self, family: &mut Reachability<'_>, db: Uuid, mut probed: Vec<OrphanProbe<'a>>, pass: &mut OrphanPass<'a>,
        expired: &BTreeSet<ObjectKey>, ended: bool, witnessed_lower: Option<rtdb_domain::lapse::WitnessedLower>,
        rooted_through: Option<u64>, covers: Option<&unrooted_uploads::RootCover>,
    ) -> Result<()> {
        let collection = CollectionRecords::new(self.storage.store().as_ref());
        // Recheck claims and refresh reachability once strictly after every probe in this pass
        // has begun, preserving the per-key happens-before order without O(N^2) claim listings
        // or per-candidate reachability cache wipes.
        let rechecked_claims = ClaimsAfter::list(&collection, db, witnessed_lower).await?;
        let claims = self.project_claims(&rechecked_claims, rooted_through, covers).await?;
        // An archive upload past its floor has expired: no claim or log tail keeps it, only reach does.
        let expired_claims = claims.with(Claims::default());
        family.refresh(db).await?;
        // The claims name each file, so a root object can go before the files it reaches: they stay candidates
        // without it, in this pass and in one that follows a crash.
        probed.sort_by_key(|(key, ..)| durable_roots::root_key_position(db, key).is_none());
        for (key, claims_of_key, probe) in probed {
            if Self::pause_orphans(pass) { break; }
            let names_root = self.refresh_withdrawn(family, db, key, pass).await?;
            if Self::new_upload_claim(&rechecked_claims, key, claims_of_key) { continue; }
            let evidence = Self::upload_evidence(key, expired, &expired_claims, &claims);
            self.settle_upload(family, db, (key, claims_of_key, probe), pass, evidence, ended, names_root).await?;
        }
        Ok(())
    }

    fn upload_evidence<'a>(
        key: &ObjectKey, expired: &BTreeSet<ObjectKey>, expired_claims: &'a Listing<Claims>, claims: &'a Listing<Claims>,
    ) -> &'a Listing<Claims> {
        if expired.contains(key) { expired_claims } else { claims }
    }

    fn pause_orphans(pass: &mut OrphanPass<'_>) -> bool {
        // After a deletion, so that every pass gets on. The rest keeps the due.
        if pass.deleted.is_empty() || !rtdb_effects::act::stops() { return false; }
        pass.pending += 1;
        true
    }

    async fn refresh_withdrawn(
        &self, family: &mut Reachability<'_>, db: Uuid, key: &ObjectKey, pass: &mut OrphanPass<'_>,
    ) -> Result<bool> {
        let names_root = durable_roots::root_key_position(db, key).is_some();
        if pass_step::needs_withdrawn_roots(pass.withdrawn.is_some(), names_root) {
            pass.withdrawn = Some(self.withdrawn_roots(family, db).await?);
        }
        Ok(names_root)
    }

    fn new_upload_claim(rechecked_claims: &ClaimsAfter, key: &ObjectKey, claims_of_key: &[Claim]) -> bool {
        rechecked_claims.get(key).is_some_and(|now| now.iter().any(|claim| !claims_of_key.contains(claim)))
    }

    async fn settle_upload<'a>(
        &self, family: &mut Reachability<'_>, db: Uuid, (key, claims_of_key, probe): OrphanProbe<'a>,
        pass: &mut OrphanPass<'a>, evidence: &Listing<Claims>, ended: bool, names_root: bool,
    ) -> Result<()> {
        // A header read before the probe could predate a completed upload.
        let Some(seal) = self.upload_seal(db, key, pass).await? else { return Ok(()) };
        let Some(unneeded) = self.upload_reach(family, db, key, claims_of_key, seal, pass, evidence, ended).await? else { return Ok(()) };
        let Some(unneeded) = self.upload_root(family, db, key, claims_of_key, seal, pass, unneeded).await? else { return Ok(()) };
        let Some(unneeded) = self.upload_readers(family, db, key, claims_of_key, seal, pass, unneeded).await? else { return Ok(()) };
        self.close_orphan(family, db, (key, claims_of_key, probe), seal, pass, names_root, unneeded).await
    }

    async fn upload_seal(&self, db: Uuid, key: &ObjectKey, pass: &mut OrphanPass<'_>) -> Result<Option<Option<UnitSeal>>> {
        match self.seal_of(key).await {
            Err(error) if is_damaged(&error) => {
                self.report_unsettled(db, [key]);
                pass.pending += 1;
                Ok(None)
            }
            Ok(seal) => Ok(Some(seal)),
            Err(error) => Err(error),
        }
    }

    async fn upload_reach<'a>(
        &self, family: &mut Reachability<'_>, db: Uuid, key: &ObjectKey, claims_of_key: &'a [Claim], seal: Option<UnitSeal>,
        pass: &mut OrphanPass<'a>, evidence: &Listing<Claims>, ended: bool,
    ) -> Result<Option<rtdb_reclaim::Unneeded>> {
        let Some(decision) = self.orphan_decision(family, db, key, evidence, ended, pass).await else { return Ok(None) };
        match decision {
            RemovalDecision::Keep(KeepReason::ReachableBy(reader)) => {
                self.transfer_upload(family, db, key, claims_of_key, seal, pass, reader).await?;
                Ok(None)
            }
            RemovalDecision::Keep(KeepReason::LiveClaim | KeepReason::UnsettledRetirement | KeepReason::UnknownCoverage) => Ok(None),
            RemovalDecision::Delete(unneeded) => Ok(Some(unneeded)),
        }
    }

    async fn transfer_upload<'a>(
        &self, family: &mut Reachability<'_>, db: Uuid, key: &ObjectKey, claims_of_key: &'a [Claim], seal: Option<UnitSeal>,
        pass: &mut OrphanPass<'a>, reader: Uuid,
    ) -> Result<()> {
        let collection = CollectionRecords::new(self.storage.store().as_ref());
        if let Some(held) = family.takes_custody(reader, key).await? {
            self.release_rooted(&collection, db, &[(&held, seal, claims_of_key)]).await?;
            pass.batch.beaten(seal, claims_of_key);
        }
        Ok(())
    }

    async fn orphan_decision(
        &self, family: &mut Reachability<'_>, db: Uuid, key: &ObjectKey, evidence: &Listing<Claims>,
        ended: bool, pass: &mut OrphanPass<'_>,
    ) -> Option<RemovalDecision> {
        match family.decide(db, key, None, evidence, ended, ReachReaders::Any).await {
            Ok(decision) => Some(decision),
            Err(error) => {
                tracing::warn!(database = %db, object = %key, code = error.code.name,
                    "Keeping orphan candidate because reachability could not be proved");
                pass.first_error.get_or_insert(error);
                None
            }
        }
    }

    async fn upload_root<'a>(
        &self, family: &mut Reachability<'_>, db: Uuid, key: &ObjectKey, claims_of_key: &'a [Claim], seal: Option<UnitSeal>,
        pass: &mut OrphanPass<'a>, mut unneeded: rtdb_reclaim::Unneeded,
    ) -> Result<Option<rtdb_reclaim::Unneeded>> {
        let collection = CollectionRecords::new(self.storage.store().as_ref());
        match self.root_custody(family, db, key).await? {
            RootCustody::Covered(held) => {
                self.release_rooted(&collection, db, &[(&held, seal, claims_of_key)]).await?;
                pass.batch.beaten(seal, claims_of_key);
                return Ok(None);
            }
            RootCustody::Held => return Ok(None),
            RootCustody::Unheld(since) => {
                if let Some(since) = since { unneeded = unneeded.earliest(since); }
            }
        }
        Ok(Some(unneeded))
    }

    async fn upload_readers<'a>(
        &self, family: &mut Reachability<'_>, db: Uuid, key: &ObjectKey, claims_of_key: &'a [Claim], seal: Option<UnitSeal>,
        pass: &mut OrphanPass<'a>, unneeded: rtdb_reclaim::Unneeded,
    ) -> Result<Option<rtdb_reclaim::Unneeded>> {
        let collection = CollectionRecords::new(self.storage.store().as_ref());
        let (erase_reader, erase_err, unneeded) = Self::find_erase_reader(family, key, claims_of_key, unneeded).await;
        if let Some(reader) = erase_reader {
            if let Some(held) = family.takes_custody(reader, key).await? {
                self.release_rooted(&collection, db, &[(&held, seal, claims_of_key)]).await?;
                pass.batch.beaten(seal, claims_of_key);
            }
            return Ok(None);
        }
        if let Some(error) = erase_err {
            tracing::warn!(database = %db, object = %key, code = error.code.name,
                "Keeping erase-job candidate because erase reachability could not be proved");
            pass.first_error.get_or_insert(error);
            return Ok(None);
        }
        Ok(Some(unneeded))
    }

    async fn find_erase_reader(
        family: &mut Reachability<'_>, key: &ObjectKey, claims_of_key: &[Claim], mut unneeded: rtdb_reclaim::Unneeded,
    ) -> (Option<Uuid>, Option<Anomaly>, rtdb_reclaim::Unneeded) {
        let issuers = Self::erase_issuers(claims_of_key);
        let mut erase_reader = None;
        let mut erase_err = None;
        for &issuer in &issuers {
            match family.erase_reader(issuer, key).await {
                Ok(Reader::Found(reader)) => { erase_reader = Some(reader); break; }
                Ok(Reader::Absent(since)) => unneeded = unneeded.earliest(since),
                Err(error) => {
                    erase_err.get_or_insert(error);
                }
            }
        }
        (erase_reader, erase_err, unneeded)
    }

    fn erase_issuers(claims: &[Claim]) -> BTreeSet<Uuid> {
        claims.iter().filter_map(|claim| match claim.claimant {
            Claimant::EraseJob { issuer, .. } => Some(issuer),
            Claimant::WriterEpoch { .. } | Claimant::LogTail { .. } | Claimant::Rewrite(_) => None,
        }).collect()
    }

    async fn close_orphan<'a>(
        &self, family: &mut Reachability<'_>, db: Uuid, (key, claims_of_key, probe): OrphanProbe<'a>, seal: Option<UnitSeal>,
        pass: &mut OrphanPass<'a>, names_root: bool, unneeded: rtdb_reclaim::Unneeded,
    ) -> Result<()> {
        let store = self.storage.store().as_ref();
        let Some(unneeded) = Self::after_withdrawal(family, key, pass, names_root, unneeded).await else { return Ok(()) };
        if !self.outlives_points(family, db, key).await? {
            pass.pending += 1;
            return Ok(());
        }
        if !probe.close_after(store, unneeded).await? || self.seal_of(key).await? != seal { return Ok(()); }
        self.delete_orphan(family, key, claims_of_key, seal, pass).await
    }

    async fn after_withdrawal(
        family: &Reachability<'_>, key: &ObjectKey, pass: &mut OrphanPass<'_>, names_root: bool,
        mut unneeded: rtdb_reclaim::Unneeded,
    ) -> Option<rtdb_reclaim::Unneeded> {
        if !names_root && let Some(withdrawn) = &mut pass.withdrawn {
            if withdrawn.hold(&family.probes, key).await {
                pass.pending += 1;
                return None;
            }
            unneeded = unneeded.earliest(withdrawn.since);
        }
        Some(unneeded)
    }

    async fn delete_orphan<'a>(
        &self, family: &mut Reachability<'_>, key: &ObjectKey, claims_of_key: &'a [Claim], seal: Option<UnitSeal>, pass: &mut OrphanPass<'a>,
    ) -> Result<()> {
        let OrphanPass { batch, deleted, .. } = pass;
        // X08-3: an unanswered upload of a missing sealed object can still store its bytes. The closed name refuses to
        // publish them, and the claim stays until its keyring opens them no more.
        let ringed = claims_of_key.iter().any(|claim| claim.ring.is_some());
        let missing_sealed = collection_step::is_unstored_upload(rtdb_unit_contract::unit_name::is_unit(key), seal.is_some(), ringed);
        let scopes = claim_lease_scopes(claims_of_key);
        if missing_sealed {
            batch.orphan(Release::Missing(claims_of_key), &scopes);
            return Ok(());
        }
        let gone = self.puncture_then_delete(family, batch, key, seal, &scopes, None).await?;
        batch.orphan(Release::Deleted(gone, claims_of_key), &scopes);
        deleted.push(key.clone());
        Ok(())
    }

    fn collect_erase_jobs(tags: &ClaimsAfter) -> (BTreeSet<(Uuid, u64)>, BTreeSet<Uuid>) {
        let jobs: BTreeSet<(Uuid, u64)> = tags.values().flatten()
            .filter_map(|claim| match claim.claimant { Claimant::EraseJob { issuer, position, .. } => Some((issuer, position)), _ => None })
            .collect();
        let issuers = jobs.iter().map(|&(issuer, _)| issuer).collect();
        (jobs, issuers)
    }

    fn collect_unrooted_tail(by_object: &BTreeMap<ObjectKey, Vec<ClaimEvidence>>) -> BTreeSet<ObjectKey> {
        by_object.iter()
            .filter(|(_, claims)| claims.iter().any(|claim| matches!(claim.claimant, ClaimantKind::LogTail(_))))
            .map(|(key, _)| key.clone()).collect()
    }

    async fn collect_active_erases(
        &self, erase_jobs: &BTreeSet<(Uuid, u64)>, erase_issuers: BTreeSet<Uuid>, mut since: ReadSince,
    ) -> Result<(BTreeSet<(Uuid, u64)>, ReadSince)> {
        let mut active_erases = BTreeSet::new();
        for issuer in erase_issuers {
            let active = self.storage.active_erases(issuer).await?;
            since = since.earliest(active.listed.since());
            active_erases.extend(active.listed.iter().map(|&position| (issuer, position)));
            if active.short.is_some() {
                active_erases.extend(erase_jobs.iter().filter(|&&(of, position)| {
                    collection_w50_step::possibly_active(of == issuer, position, active.retired)
                }));
            }
        }
        Ok((active_erases, since))
    }

    /// What keeps each claimed object, as the decisions take it. The active erases are listed after the claims that name
    /// them, and an entry precedes the claims of its job, so a job that the ledger does not name has finished. Where the
    /// ledger lost an entry this does not follow, so each job above its frontier counts as active: only the files that those
    /// jobs claimed stay, and the incident is raised in every pass. `covers` is `None` once the database ended, which releases
    /// every claim.
    async fn project_claims(
        &self, tags: &ClaimsAfter, rooted_through: Option<u64>, covers: Option<&unrooted_uploads::RootCover>,
    ) -> Result<Listing<Claims>> {
        let (erase_jobs, erase_issuers) = Self::collect_erase_jobs(tags);
        let (active_erases, since) = self.collect_active_erases(&erase_jobs, erase_issuers, tags.since()).await?;
        let by_object: BTreeMap<_, Vec<_>> = tags.iter().map(|(key, claims)| {
            let effective = claims.iter().filter(|claim| {
                Self::effective_claim(claim, rooted_through)
            }).map(|claim| claim_evidence(claim, tags.lower(), covers)).collect();
            (key.clone(), effective)
        }).collect();
        let unrooted_tail = Self::collect_unrooted_tail(&by_object);
        Ok(tags.with(Claims { by_object, active_erases, unrooted_tail }).joined(since))
    }

    fn effective_claim(claim: &Claim, rooted_through: Option<u64>) -> bool {
        match claim.claimant {
            Claimant::LogTail { position, .. } => collection_w50_step::tail_outstanding(position, rooted_through),
            Claimant::WriterEpoch { .. } | Claimant::Rewrite(_) | Claimant::EraseJob { .. } => true,
        }
    }

    /// The roots of `db` whose object may still be listed while its register neither holds nor supersedes them. A writer
    /// that stages one again makes it the newest base of a recovery, so no file it names goes before its object does.
    ///
    /// Call it after the refresh that the deletions rest on. A root released since then is still held by that evidence,
    /// and one released before then is seen here. A claim comes before its object and the object is written only while
    /// the register holds the root, so a claim or a listed object shows every upload that can still land.
    /// Each name gives the root ([`durable_roots::root_key_identity`]), so an object that cannot be read hides nothing.
    /// A name this node does not know could be any root, so it stops the pass.
    /// An ended database has no recovery to protect.
    async fn withdrawn_roots(&self, family: &Reachability<'_>, db: Uuid) -> Result<WithdrawnRoots> {
        let store = self.storage.store().as_ref();
        let records = CollectionRecords::new(store);
        let mut withdrawn = WithdrawnRoots {
            roots: BTreeSet::new(), unreadable: BTreeSet::new(), since: family.root_set.since(),
        };
        if family.disposed || records.has_final_retirement(db).await? { return Ok(withdrawn); }
        let (keys, since) = named_objects(store, db).await?;
        withdrawn.since = withdrawn.since.earliest(since);
        Self::add_withdrawn(store, &records, db, keys, &mut withdrawn).await?;
        Ok(withdrawn)
    }

    /// Adds each root that `keys` name, that the register does not supply and whose object can still be there.
    async fn add_withdrawn(
        store: &UnitStore, records: &CollectionRecords<'_>, db: Uuid, keys: BTreeSet<ObjectKey>, withdrawn: &mut WithdrawnRoots,
    ) -> Result<()> {
        // The register is read last: a writer registers a root before it claims the object.
        let register = records.read_root_register(db).await?;
        for key in keys {
            let Some(root) = Self::withdrawn_identity(db, &key, register.as_ref()) else { continue };
            if Self::settled_absence(store, &key).await { continue; }
            withdrawn.roots.insert((db, root.0, root.1));
        }
        Ok(())
    }

    fn withdrawn_identity(db: Uuid, key: &ObjectKey, register: Option<&RootRegister>) -> Option<RegisteredRoot> {
        let root = durable_roots::root_key_identity(db, key)?;
        (!register.is_some_and(|register| register.supplies(root))).then_some(root)
    }

    async fn settled_absence(store: &UnitStore, key: &ObjectKey) -> bool {
        // Only a settled name can never hold an object again.
        let missing = matches!(store.head_fresh(key).await, Err(StorageError::MissingObject(_)));
        let settled = missing && matches!(store.retirement_state(key).await, Ok(RetirementState::Settled));
        collection_w50_step::retired_row_gone(missing, settled)
    }

    /// Reclaims late-completed ciphertext catalog pages under `catalog/<db_hex>` whose upload keyring was already
    /// tombstoned in both regions (`KeyringRegions::Retired`) and which no current root or birth edge in the lineage
    /// reaches. Records `RetiredKeyLease(Unbounded)` before deletion (`F13-Q13`).
    async fn sweep_retired_catalog_pages(&self, family: &mut Reachability<'_>, db: Uuid, ended: bool) -> Result<usize> {
        let store = self.storage.store().as_ref();
        let listed = inventory_names(store, &page_directory(database_id(db))?).await?;
        if listed.is_empty() {
            return Ok(0);
        }
        let mut candidates = self.unaccounted_pages(db, listed).await?;
        if candidates.is_empty() || !self.protect_live_pages(family, db, &mut candidates).await? {
            return Ok(0);
        }
        let probed = self.probe_retired_pages(db, candidates).await?;
        self.delete_retired_pages(family, db, ended, probed).await
    }

    /// Only the pages in this pass need claim evidence. The directory can arrive in any order,
    /// while probes already follow the ordered candidate set. Validate the entire claim walk in both cases.
    async fn claimed_pages<P: Send + Sync>(
        collection: &CollectionRecords<'_>, db: Uuid, pages: &mut [P], key: impl Fn(&P) -> &ObjectKey + Send + Sync,
    ) -> Result<Listing<BTreeSet<ObjectKey>>> {
        if !pages.is_sorted_by(|left, right| key(left) <= key(right)) {
            pages.sort_unstable_by(|left, right| key(left).cmp(key(right)));
        }
        collection.fold_claim_names(db, BTreeSet::new(), |claimed, claim, _| {
            if pages.binary_search_by(|page| key(page).cmp(&claim.object)).is_ok() { claimed.insert(claim.object); }
        }).await
    }

    /// Only listed pages can survive the subtraction.
    /// Even an empty remainder still requires the whole retirement walk to succeed.
    async fn unaccounted_pages(&self, db: Uuid, mut listed: Vec<ObjectKey>) -> Result<BTreeSet<ObjectKey>> {
        let collection = CollectionRecords::new(self.storage.store().as_ref());
        let claimed = Self::claimed_pages(&collection, db, &mut listed, |key| key).await?.into_value();
        let mut candidates = catalog_candidates::unaccounted(listed, &claimed);
        drop(claimed);
        Self::visit_retirement_names(&collection, db, |key| { candidates.remove(&key); }).await?;
        Ok(candidates)
    }

    /// Remove the objects of `db` that a claim or a retirement record answers for.
    async fn accounted_objects(&self, db: Uuid, candidates: &mut BTreeSet<ObjectKey>) -> Result<()> {
        let collection = CollectionRecords::new(self.storage.store().as_ref());
        *candidates = collection.unclaimed_candidates(db, std::mem::take(candidates)).await?;
        Self::visit_retirement_names(&collection, db, |key| { candidates.remove(&key); }).await
    }

    async fn visit_retirement_names(
        collection: &CollectionRecords<'_>, db: Uuid, mut visit: impl FnMut(ObjectKey) + Send,
    ) -> Result<()> {
        let records = collection.retirement_records(db).await?;
        futures::pin_mut!(records);
        while let Some(record) = records.next().await {
            let (_, record) = record?;
            for object in record.retired.into_iter().chain(record.added) {
                visit(object.into_key());
            }
        }
        if let Some(final_record) = collection.final_retirement(db).await? {
            for object in final_record.retired { visit(object.into_key()); }
        }
        Ok(())
    }

    /// Takes the pages that a current root reaches out of `candidates`. Answers false where none is left, or where a root
    /// cannot be read and any page could be its own.
    async fn protect_live_pages(&self, family: &Reachability<'_>, db: Uuid, candidates: &mut BTreeSet<ObjectKey>) -> Result<bool> {
        // Discard each reached key immediately. The walk need not retain the
        // live pages of this family, including those outside the listed database.
        let cache = crate::storage::page_cache(self.storage.options());
        let mut names_cache: BTreeMap<Uuid, _> = BTreeMap::new();
        for &(owner, through, digest) in &family.root_set.live {
            let names = match cached_names(self.storage, owner, &mut names_cache).await {
                Ok(names) => names,
                Err(error) => {
                    tracing::debug!(database = %db, code = error.code.name,
                        "Skipping retired catalog page sweep while root object names are unreadable");
                    return Ok(false);
                }
            };
            let root = root_ref(owner, Lsn(through), digest);
            let pages = reachable_pages(root, Arc::clone(self.storage.store()), names, Arc::clone(&cache), self.storage.head_codec());
            if !protect_pages(db, candidates, pages).await { return Ok(false); }
        }
        Ok(true)
    }

    /// Begins the deletion of each page whose keyring is retired in both regions.
    async fn probe_retired_pages(
        &self, db: Uuid, candidates: BTreeSet<ObjectKey>,
    ) -> Result<Vec<(ObjectKey, UnitSeal, RetirementProbe)>> {
        let mut probed = Vec::new();
        for key in candidates {
            let Some(seal) = self.readable_seal(db, &key).await? else { continue };
            if self.storage.units().keys().settle(seal.ring()).await? != KeyringRegions::Retired {
                continue;
            }
            let probe = RetirementProbe::begin(self.storage.store().as_ref(), &key).await?;
            probed.push((key, seal, probe));
        }
        Ok(probed)
    }

    async fn readable_seal(&self, db: Uuid, key: &ObjectKey) -> Result<Option<UnitSeal>> {
        match self.seal_of(key).await {
            Err(error) if is_damaged(&error) => {
                self.report_unsettled(db, [key]);
                Ok(None)
            }
            result => result,
        }
    }

    /// Deletes each of the `probed` pages that nothing claims or reaches, and answers how many went.
    async fn delete_retired_pages(
        &self, family: &mut Reachability<'_>, db: Uuid, ended: bool, mut probed: Vec<(ObjectKey, UnitSeal, RetirementProbe)>,
    ) -> Result<usize> {
        let store = self.storage.store().as_ref();
        let (mut deleted, mut leases) = (0usize, RetirementLeases::new(db));
        if !probed.is_empty() {
            let current_claims = Self::claimed_pages(&CollectionRecords::new(store), db, &mut probed, |page| &page.0).await?;
            family.refresh(db).await?;
            let mut withdrawn = self.withdrawn_roots(family, db).await?;
            // A claimed page stays below, so the decision is about pages without one.
            let no_claims = current_claims.with(Claims::default());
            for (key, seal, probe) in probed {
                let unneeded = page_unneeded(family, db, &key, &current_claims, &no_claims, ended, withdrawn.since).await;
                let Some(unneeded) = unneeded else { continue };
                let removed = self.delete_retired_page(family, db, &key, seal, probe, unneeded, &mut withdrawn, &mut leases).await?;
                deleted += usize::from(removed);
            }
        }
        Ok(deleted)
    }

    async fn delete_retired_page(
        &self, family: &mut Reachability<'_>, db: Uuid, key: &ObjectKey, seal: UnitSeal, probe: RetirementProbe,
        unneeded: rtdb_reclaim::Unneeded, withdrawn: &mut WithdrawnRoots, leases: &mut RetirementLeases,
    ) -> Result<bool> {
        if withdrawn.hold(&family.probes, key).await { return Ok(false); }
        if !self.outlives_points(family, db, key).await? { return Ok(false); }
        let store = self.storage.store().as_ref();
        if !probe.close_after(store, unneeded).await? || self.seal_of(key).await? != Some(seal) { return Ok(false); }
        // These keyrings were already settled in both regions. Only the page is deleted.
        leases.prepare(self, &[LeaseScope::Unbounded]).await?;
        self.storage.object_retirement().retire(store, key).await?;
        Ok(true)
    }

    /// Deletes `key`, which no current root of the lineage reaches, after puncturing it under `seal` (IDEAL §5, GC
    /// step 4). The stored header remains available for a retry until the recovery region settles the puncture. The caller
    /// closed the name of `key`, or gives the evidence for a `key` of an ended database whose family closes none.
    async fn puncture_then_delete(
        &self, family: &mut Reachability<'_>, batch: &mut RetirementBatch<'_>, key: &ObjectKey,
        seal: Option<UnitSeal>, scopes: &[LeaseScope], ungated: Option<Abandoned>,
    ) -> Result<Retired> {
        let punctured = match seal {
            Some(seal) => self.unshared(family, batch.leases.db, vec![(key.clone(), Some(seal))]).await?.into_iter().next().and(Some(seal)),
            None => None,
        };
        if let Some(seal) = punctured {
            self.puncture_before_delete(batch, key, seal, scopes).await?;
        }
        let (retirement, store) = (self.storage.object_retirement(), self.storage.store().as_ref());
        match ungated {
            Some(abandoned) => retirement.retire_ungated(store, abandoned).await,
            None => retirement.retire(store, key).await,
        }
    }

    async fn puncture_before_delete(
        &self, batch: &mut RetirementBatch<'_>, key: &ObjectKey, seal: UnitSeal, scopes: &[LeaseScope],
    ) -> Result<()> {
        let db = batch.leases.db;
        batch.leases.prepare(self, scopes).await?;
        let collection = match self.storage.units().puncture_object(key, seal).await {
            Ok(()) => KeyringCollection::PuncturedObjects,
            Err(StorageError::KeyPunctured { .. } | StorageError::UnitKeyMissing { .. }) => KeyringCollection::RecordedRetirement,
            Err(error) => return Err(error.into()),
        };
        let ring = seal.ring();
        let regions = self.storage.units().keys().settle(ring).await?;
        require_regional_collection(ring, collection, regions)?;
        // The header can be the only replay evidence (final retirement and disposal).
        // Preserve a fresh deadline before losing it, even if the batch never finishes.
        CollectionRecords::new(self.storage.store().as_ref()).witness_retirement(db, scopes, &self.time).await?;
        batch.ring(ring, scopes).objects.insert(key.clone(), Puncture::Settled);
        Ok(())
    }

    /// Collects the disposed `db_id`, for the node its `dispose` item fires on: carries out its retirement records, the
    /// last of which retires everything its roots reached, deletes what it uploaded that nothing reaches, and once no
    /// fork child needs one of its pins sweeps its own prefixes, keeping what a member of its lineage still reaches.
    /// Its lineage manifest stays while it has fork children, which the last of them removes.
    pub async fn collect_disposed(&self, db_id: Uuid) -> Result<DisposalProgress> {
        match disposal(self.storage.store().as_ref(), db_id).await? {
            Disposal::Disposing => Ok(self.dispose_pass(db_id).await?.1),
            Disposal::Absent => self.disposal_progress(db_id).await,
            Disposal::Undisposed => Err(Anomaly::from_code(crate::errors::NOT_DISPOSED, "The database id is not disposed")),
        }
    }

    pub(super) async fn disposal_progress(&self, db_id: Uuid) -> Result<DisposalProgress> {
        let collection = CollectionRecords::new(self.storage.store().as_ref());
        let Some(settled) = collection.finish_disposal(db_id, self.storage.object_retirement()).await? else {
            return Ok(DisposalProgress::Remaining { until: self.next_disposal_pass() });
        };
        let now = self.time.observe().await?;
        if settled.lease_deadline.judge(now) == rtdb_reclaim_ledger::deadline::Verdict::Past {
            Ok(DisposalProgress::Gone(settled))
        } else {
            Ok(DisposalProgress::Remaining {
                until: Timestamp(disposal_plan::later_timestamp(settled.lease_deadline.as_timestamp().0, self.next_disposal_pass().0)),
            })
        }
    }

    async fn dispose_pass(&self, db_id: Uuid) -> Result<(Collected, DisposalProgress)> {
        let store = self.storage.store().as_ref();
        let collection = CollectionRecords::new(store);
        // The deadline worker must observe or fence every admitted upload before we delete objects or their tags.
        match disposal_evidence::verdict(self, db_id, Ending::Recorded).await? {
            DisposalVerdict::Await(_) | DisposalVerdict::RecordUnread(_) | DisposalVerdict::Retire(_) =>
                return Ok((Collected::default(), DisposalProgress::Remaining { until: self.next_disposal_pass() })),
            DisposalVerdict::Sweep | DisposalVerdict::Gone(_) => {}
        }
        refuse_owner_references(store, db_id).await?;
        self.delete_root_register_with_leases(db_id).await?;
        self.retire_disposed_log(db_id).await?;
        if self.awaits_lost_cut(db_id).await? {
            return Ok((Collected { deleted: 0, pending: 1, revisit: None }, DisposalProgress::Remaining { until: self.next_disposal_pass() }));
        }
        let mut family = Reachability::of(self, db_id).await?;
        let mut collected = self.settle_records(&mut family, db_id, collection.retirements(db_id).await?).await?;
        self.collect_disposed_objects(&mut family, db_id, &mut collected).await?;
        self.advance_disposal(family, db_id, collected).await
    }

    async fn retire_disposed_log(&self, db_id: Uuid) -> Result<()> {
        let collection = CollectionRecords::new(self.storage.store().as_ref());
        // F13-9: once disposal is admitted (retention hold elapsed and tombstone written), a dropped or
        // unsealed-fork database is unreadable and its own log segments can be retired immediately without
        // waiting for live forks that still depend on its patches to reach Gone.
        if let Some(tombstone) = collection.tombstones(db_id).await?.into_iter().next()
            && matches!(tombstone.ending(), DisposalEnd::Dropped { .. } | DisposalEnd::UnsealedFork { .. })
        {
            disposed_log::retire(&collection, Some(self.time.as_ref()), db_id, &tombstone).await?;
        }
        Ok(())
    }

    async fn collect_disposed_objects(
        &self, family: &mut Reachability<'_>, db_id: Uuid, collected: &mut Collected,
    ) -> Result<()> {
        let collection = CollectionRecords::new(self.storage.store().as_ref());
        if let Some(final_record) = collection.final_retirement(db_id).await? {
            let final_collected = self.settle_final_retirement(family, db_id, &final_record).await?;
            collected.deleted += final_collected.deleted;
            collected.pending += final_collected.pending;
        }
        collected.deleted += self.collect_orphans(family, db_id, None).await?.deleted;
        if collected.pending > 0 {
            collected.deleted += self.sweep_unpinned_disposed_roots(family, db_id).await?;
        }
        Ok(())
    }

    /// Retires root objects of a disposed database once no fork edge or child birth reference pins any root of it,
    /// even while shared data files or patches keep `FinalRetirement` pending for living forks.
    async fn sweep_unpinned_disposed_roots(&self, family: &mut Reachability<'_>, db_id: Uuid) -> Result<usize> {
        let store = self.storage.store().as_ref();
        let probed = Self::probe_unpinned_roots(store, db_id).await?;
        if probed.is_empty() { return Ok(0); }
        let collection = CollectionRecords::new(store);
        let current_claims = collection.claims_listing(db_id).await?;
        let no_claims = current_claims.with(Claims::default());
        family.refresh(db_id).await?;
        if !collection.is_disposed(db_id).await? { return Ok(0); }
        let mut deleted = 0;
        for (key, probe) in probed {
            let claimed = current_claims.contains_key(&key);
            deleted += usize::from(self.delete_unpinned(family, db_id, key, probe, claimed, &no_claims).await?);
        }
        Ok(deleted)
    }

    async fn delete_unpinned(
        &self, family: &mut Reachability<'_>, db_id: Uuid, key: ObjectKey, probe: RetirementProbe,
        claimed: bool, no_claims: &Listing<Claims>,
    ) -> Result<bool> {
        if claimed { return Ok(false); }
        let store = self.storage.store().as_ref();
        let RemovalDecision::Delete(unneeded) = family.decide(db_id, &key, None, no_claims, true, ReachReaders::Any).await? else {
            return Ok(false);
        };
        if !probe.close_after(store, unneeded).await? { return Ok(false); }
        self.storage.object_retirement().retire(store, &key).await?;
        Ok(true)
    }

    async fn probe_unpinned_roots(store: &UnitStore, db_id: Uuid) -> Result<Vec<(ObjectKey, RetirementProbe)>> {
        let (fork_edges, birth_roots) = root_objects::lineage_protected_roots(store, db_id).await?.into_value();
        if !collection_w50_step::roots_unpinned(fork_edges.len(), birth_roots.len()) {
            return Ok(Vec::new());
        }
        let keys = durable_roots::root_keys(store, db_id).await?;
        let mut probed = Vec::with_capacity(keys.len());
        for key in keys {
            let probe = RetirementProbe::begin(store, &key).await?;
            probed.push((key, probe));
        }
        Ok(probed)
    }

    async fn advance_disposal(
        &self, mut family: Reachability<'_>, db_id: Uuid, mut collected: Collected,
    ) -> Result<(Collected, DisposalProgress)> {
        // The claims that a pass left when it was asked to stop are no uploads that the sweep has to wait for and tell of.
        if rtdb_effects::act::stopped_short() {
            return Ok((collected, DisposalProgress::Remaining { until: self.next_disposal_pass() }));
        }
        if let Some(until) = self.wait_for_leaf(&mut family, db_id, &mut collected).await? {
            return Ok((collected, DisposalProgress::Remaining { until }));
        }
        if let Some(until) = self.disposal_pending(db_id).await? {
            return Ok((collected, DisposalProgress::Remaining { until }));
        }
        self.sweep_after_cut(&mut family, db_id, collected).await
    }

    async fn wait_for_leaf(
        &self, family: &mut Reachability<'_>, db_id: Uuid, collected: &mut Collected,
    ) -> Result<Option<Timestamp>> {
        if pass_step::is_settled(collected.pending) { return Ok(None); }
        if self.certified_leaf_birth_release(family, db_id, collected).await? { return Ok(None); }
        self.pending_disposal_time(family, db_id).await.map(Some)
    }

    async fn pending_disposal_time(&self, family: &mut Reachability<'_>, db_id: Uuid) -> Result<Timestamp> {
        let collection = CollectionRecords::new(self.storage.store().as_ref());
        // The final retirement waits on the objects a live database still reaches, condemned ones among them.
        let kept = collection.final_retirement(db_id).await?
            .map_or_else(Vec::new, |record| record.retired.into_iter().map(RetiredObject::into_key).collect());
        let (condemned, incidents) = self.condemned_kept(family, db_id, kept).await?;
        if !incidents.is_empty() {
            return Err(super::erasure::ErasureIncident::failure(&incidents));
        }
        Ok(Timestamp(pass_step::runs_again(condemned.map(|at| at.0), self.next_disposal_pass().0)))
    }

    async fn sweep_after_cut(
        &self, family: &mut Reachability<'_>, db_id: Uuid, mut collected: Collected,
    ) -> Result<(Collected, DisposalProgress)> {
        let collection = CollectionRecords::new(self.storage.store().as_ref());
        // The sweep takes every object and every claim, and the series keys go after it.
        if self.awaits_lost_cut(db_id).await? {
            return Ok((collected, DisposalProgress::Remaining { until: self.next_disposal_pass() }));
        }
        let swept = self.sweep_disposed(family, db_id).await?;
        collected.deleted += swept.deleted;
        if !swept.incidents.is_empty() {
            return Err(super::erasure::ErasureIncident::failure(&swept.incidents));
        }
        if !swept.gone {
            let until = Timestamp(pass_step::runs_again(swept.condemned.map(|at| at.0), self.next_disposal_pass().0));
            return Ok((collected, DisposalProgress::Remaining { until }));
        }
        let parent = collection.tombstones(db_id).await?.first().and_then(Tombstone::parent);
        let (deleted, progress) = self.forget_ended(db_id).await?;
        collected.deleted += deleted;
        self.collect_ancestors(parent, &mut collected).await?;
        Ok((collected, progress))
    }

    async fn collect_ancestors(&self, parent: Option<Uuid>, collected: &mut Collected) -> Result<()> {
        let store = self.storage.store().as_ref();
        if let Some(mut live) = parent {
            let mut ancestry = lineage::Ancestry::of(store, live);
            loop {
                self.collect_live_ancestor(live, collected).await?;
                let Some(inherited) = ancestry.parent().await? else { break };
                live = inherited.birth.database;
            }
        }
        Ok(())
    }

    async fn collect_live_ancestor(&self, live: Uuid, collected: &mut Collected) -> Result<()> {
        let store = self.storage.store().as_ref();
        let collection = CollectionRecords::new(store);
        if disposal(store, live).await? == Disposal::Undisposed && !collection.has_final_retirement(live).await? {
            collected.deleted += self.collect_retired(live, None).await?.deleted;
        }
        Ok(())
    }

    async fn certified_leaf_birth_release(
        &self, family: &mut Reachability<'_>, db_id: Uuid, collected: &mut Collected,
    ) -> Result<bool> {
        let incoming = lineage::incoming_birth_catalog(self.storage.store().as_ref(), db_id).await?;
        let Some((owner, _)) = incoming else { return Ok(false) };
        let check = self.leaf_release_check(db_id, incoming.is_some()).await?;
        let Some(leaf) = self.disposed_leaf(db_id, incoming, &check).await? else { return Ok(false) };
        self.retry_leaf_retirements(family, db_id, &leaf, collected).await?;
        if pass_step::is_settled(collected.pending) {
            return Ok(true);
        }
        self.owner_answers_for_leaf(family, db_id, owner, check, leaf).await
    }

    async fn disposed_leaf(
        &self, db_id: Uuid, incoming: Option<(Uuid, RegisteredRoot)>, check: &rtdb_reclaim::BirthReleaseCheck,
    ) -> Result<Option<DisposedLeaf>> {
        if !check.may_check_kept() { return Ok(None); }
        let collection = CollectionRecords::new(self.storage.store().as_ref());
        let records = collection.retirements(db_id).await?;
        let terminal = collection.final_retirement(db_id).await?;
        Ok(collection_step::owes_retirement(records.len(), terminal.is_some())
            .then_some(DisposedLeaf { incoming, records, terminal }))
    }

    async fn leaf_release_check(&self, db_id: Uuid, has_incoming_birth: bool) -> Result<rtdb_reclaim::BirthReleaseCheck> {
        let store = self.storage.store().as_ref();
        let collection = CollectionRecords::new(store);
        let certified_disposal = collection.is_disposed(db_id).await?
            && disposing_coverage(store, self.storage.domain_name(), self.time.as_ref(), db_id).await? == Coverage::Known;
        let check = rtdb_reclaim::BirthReleaseCheck {
            certified_disposal,
            has_lineage_holds: self.has_lineage_holds(db_id).await?,
            has_pending_registry: self.disposal_pending(db_id).await?.is_some(),
            has_incoming_birth,
            kept_answered_by_owner: false,
        };
        Ok(check)
    }

    /// Settles what `leaf` still retires once more. `collected` then holds what stays pending after this attempt.
    async fn retry_leaf_retirements(
        &self, family: &mut Reachability<'_>, db_id: Uuid, leaf: &DisposedLeaf, collected: &mut Collected,
    ) -> Result<()> {
        let retry = self.settle_records(family, db_id, leaf.records.clone()).await?;
        collected.deleted += retry.deleted;
        collected.pending = retry.pending;
        if let Some(final_record) = &leaf.terminal {
            let final_retry = self.settle_final_retirement(family, db_id, final_record).await?;
            collected.deleted += final_retry.deleted;
            collected.pending += final_retry.pending;
        }
        Ok(())
    }

    /// Everything that the records of `leaf` name, with its sealed successors.
    async fn leaf_objects(&self, db_id: Uuid, leaf: &DisposedLeaf) -> Result<Walked<super::erasure::Replaced, Anomaly>> {
        let store = self.storage.store().as_ref();
        let sources = leaf.records.iter().map(|(_, record)| &record.retired)
            .chain(leaf.terminal.iter().map(|record| &record.retired));
        let mut recorded_keys = Vec::with_capacity(sources.clone().map(BTreeSet::len).sum());
        for names in sources {
            recorded_keys.extend(names.iter().map(|object| object.key().clone()));
        }
        let claims = CollectionRecords::new(store).claims(db_id).await?;
        let seals = Retirement::seal_lookup(leaf.records.iter().map(|(_, record)| record));
        super::erasure::retirement_successors(store, self.storage.units(), recorded_keys, &claims, &seals).await
    }

    /// Compact the stored names into the examined prefix in walk order.
    /// An object that can still arrive or went without a release withholds the whole answer.
    async fn sort_leaf_objects(&self, mut objects: Vec<ObjectKey>) -> Result<Option<Vec<ObjectKey>>> {
        let store = self.storage.store().as_ref();
        let (mut kept, mut examined) = (0, 0);
        while let Some(key) = objects.get(examined) {
            let Some(keep) = Self::leaf_object(store, key).await? else { return Ok(None) };
            if keep {
                if kept < examined { objects.swap(kept, examined); }
                kept += 1;
            }
            examined += 1;
        }
        objects.truncate(kept);
        Ok(Some(objects))
    }

    async fn leaf_object(store: &UnitStore, key: &ObjectKey) -> Result<Option<bool>> {
        // The claim of a sealed upload answers for its late bytes. A late root would open while its name is open.
        if !rtdb_unit_contract::unit_name::is_unit(key) && RetirementProbe::begin(store, key).await?.has_pending_send() {
            return Ok(None);
        }
        let stored = Self::stored_or_damaged(store, key).await?;
        let released = !stored && missing_birth_object_released(store, key).await?;
        Ok(collection_w50_step::leaf_custody(stored, released))
    }

    /// Whether the owner of the birth catalog answers for everything that `leaf` keeps, and nothing changed meanwhile.
    async fn owner_answers_for_leaf(
        &self, family: &mut Reachability<'_>, db_id: Uuid, owner: Uuid, mut check: rtdb_reclaim::BirthReleaseCheck,
        leaf: DisposedLeaf,
    ) -> Result<bool> {
        // A changed inventory needs another pass. A missing pending row
        // cannot shrink the obligations of this attempt.
        let walked = self.leaf_objects(db_id, &leaf).await?;
        if !names_all(db_id, &walked) { return Ok(false); }
        let objects = walked.whole()?.objects;
        let Some(kept) = self.sort_leaf_objects(objects).await? else { return Ok(false) };
        check.kept_answered_by_owner = family.answered_by_owner(owner, &kept).await?;
        if !check.ready() { return Ok(false); }
        self.leaf_stands(db_id, leaf).await
    }

    /// Whether `db_id` still is the disposed leaf that `leaf` was read as.
    async fn leaf_stands(&self, db_id: Uuid, leaf: DisposedLeaf) -> Result<bool> {
        let store = self.storage.store().as_ref();
        let collection = CollectionRecords::new(store);
        let DisposedLeaf { incoming, records, terminal } = leaf;
        // A reader may arrive while the owner is asked. Reopen the
        // actual edge and vetoes before letting a pending leaf proceed.
        Ok(collection.retirements(db_id).await? == records
            && collection.final_retirement(db_id).await? == terminal
            && collection.is_disposed(db_id).await?
            && lineage::incoming_birth_catalog(store, db_id).await? == incoming
            && self.leaf_unheld(db_id).await?)
    }

    async fn leaf_unheld(&self, db_id: Uuid) -> Result<bool> {
        let store = self.storage.store().as_ref();
        Ok(!self.has_lineage_holds(db_id).await?
            && self.disposal_pending(db_id).await?.is_none()
            && disposing_coverage(store, self.storage.domain_name(), self.time.as_ref(), db_id).await? == Coverage::Known)
    }

    /// Writes `db_id`'s create-only [`FinalRetirement`] before its tombstone: everything its own current roots reach
    /// and every object its log tail claims beyond them. It closes the claims of `db_id` first, except those of a lost database
    /// whose cut is not recorded yet ([`CollectionRecords::close_claims`]). Those close with that record, and the orphan
    /// collection reads the claims again after it.
    pub(super) async fn record_disposal(&self, db_id: Uuid, ending: DisposalEnd, include_root_objects: bool) -> Result<()> {
        let records = CollectionRecords::new(self.storage.store().as_ref());
        records.close_claims(db_id, ending).await?;
        if !records.has_final_retirement(db_id).await? {
            let store = self.storage.store().as_ref();
            super::owed_erase::require_ended_mark(self.storage, db_id, ending).await?;
            refuse_owner_references(store, db_id).await?;
            let mut retired = self.ended_reach(db_id).await?;
            if include_root_objects {
                // By name: an object that does not open is retired with the others.
                retired.extend(durable_roots::root_keys(store, db_id).await?);
            }
            // The log has ended, so its writer has no lease from after this round.
            let leases = rtdb_reclaim_ledger::deadline::Deadline::after_key_lease(self.time.observe().await?)?;
            let record = FinalRetirement::from_keys(db_id, ending, leases, retired)?;
            records.write_final_retirement(&record).await?;
        }
        Ok(())
    }

    /// Everything the ended `db_id`'s own current roots reach, and every object its log tail claims beyond them.
    async fn ended_reach(&self, db_id: Uuid) -> Result<BTreeSet<ObjectKey>> {
        let store = self.storage.store().as_ref();
        let collection = CollectionRecords::new(store);
        let roots = read_cut(store, db_id).await?;
        let mut retired = BTreeSet::new();
        let refs: Vec<DbRoot> = roots.live.into_iter().map(|(owner, through, digest)| db_root(owner, through, digest)).collect();
        self.reach(&refs, &mut retired).await?;
        for claim in collection.log_tail_claims(db_id).await? {
            retired.insert(claim.object);
        }
        Ok(retired)
    }

    /// Frees the fence slot of the family from the lost database, whatever its release still waits for
    /// ([`settle_lost_issuer`](super::owed_erase::settle_lost_issuer)). A birth attempt that expired is settled first, since an
    /// open one hides who has to be flagged.
    pub async fn settle_lost_issuer(&self, lost: ContinuedLoss) -> Result<()> {
        self.settle_birth_attempts(lost.database()).await?;
        super::owed_erase::settle_lost_issuer(self.storage, lost).await
    }

    pub async fn release_lost(&self, lost: ContinuedLoss) -> std::result::Result<Collected, LossReleaseRefusal> {
        let store = self.storage.store().as_ref();
        let db_id = lost.database();
        match disposal(store, db_id).await? {
            Disposal::Absent if !lineage::exists(store, db_id).await? => return Ok(Collected::default()),
            Disposal::Disposing => return Ok(self.dispose_pass(db_id).await?.0),
            Disposal::Absent | Disposal::Undisposed => {}
        }
        self.settle_lost_issuer(lost).await?;
        refuse_owner_references(store, db_id).await?;
        self.admit_loss(lost, None).await?;
        Ok(self.collect_after_head(db_id, true, None).await?)
    }

    /// Gives up the log of a released lost database and takes it as far as it goes now. Its successor is
    /// rooted or ended by then. It runs while the successor lives, because an erase the lost log's frames are covered by
    /// is due long before the successor leaves the lineage. It records first which pins ended with the lost database, and ends
    /// them in the lineage only then ([`CollectionRecords::release_lost_pins`]).
    async fn lost_retirement_pending(&self, lost: ContinuedLoss) -> Result<bool> {
        let records = CollectionRecords::new(self.storage.store().as_ref());
        let Some(released) = records.released_loss(lost).await? else { return Ok(false) };
        if !records.has_lost_cut(lost).await? { records.record_lost_cut(lost, self.version_at_loss(lost).await?).await?; }
        records.release_lost_pins(lost.database()).await?;
        let gone = records.retire_ended_log(self.time.as_ref(), &released).await.map(|row| row.is_gone());
        let busy = gone.as_ref().is_err_and(|error| error.category() == rtdb_value::error::AnomalyCategory::Busy);
        collection_w50_step::lost_log_waits(gone, busy)
    }

    /// The version of the last record that survived `lost`. Any readable root of the lost database gives its line, since the
    /// birth of a database fixes it for good.
    async fn version_at_loss(&self, lost: ContinuedLoss) -> Result<rtdb_storage_encoding::coord::Version> {
        let root = durable_roots::newest_cold(self.storage.store().as_ref(), lost.database()).await?
            .ok_or_else(|| Anomaly::from_code(crate::errors::LOST_ENDING, "No root of the lost database tells its versions"))?;
        root.version_line()?.version(lost.end())
    }

    /// The declared loss of `database`, or `None` where its cell records none. The log checks the proof of the cut.
    ///
    /// A loss whose proof does not verify is not released and its cut is not recorded, so nothing else tells that the remains
    /// stay. A record that is damaged and one that an outage hides can give the same error, so each such pass tells.
    async fn read_loss(&self, database: Uuid) -> Result<Option<ContinuedLoss>> {
        let standing = self.storage.standings().read(database).await.map_err(StorageRefusal::anomaly)?;
        let Some(Phase::Ended(End::Lost { successor, proof })) = standing.map(|standing| standing.phase) else { return Ok(None) };
        let read = self.time.verify_loss(DatabaseId::from(database), &proof).map_err(StorageRefusal::anomaly)
            .and_then(|cut| ContinuedLoss::new(&cut, successor));
        if let Err(error) = &read {
            let code = Some(error.code.name.to_string());
            super::erasure::ErasureIncident::DisposalWaits { database, wait: disposal_evidence::UnreadWait::LossStart { code } }
                .raise(self.storage.incidents());
        }
        read.map(Some)
    }

    pub async fn release_lost_to_dropped(
        &self, lost: ContinuedLoss, dropped: EndedDatabase,
    ) -> Result<()> {
        let store = self.storage.store().as_ref();
        let db_id = lost.database();
        if lost.successor() != dropped.database() || CollectionRecords::new(store).has_final_retirement(db_id).await? {
            return Ok(());
        }
        self.admit_dropped_successor(lost, dropped).await
    }

    async fn admit_dropped_successor(&self, lost: ContinuedLoss, dropped: EndedDatabase) -> Result<()> {
        let store = self.storage.store().as_ref();
        let db_id = lost.database();
        match disposal(store, db_id).await? {
            Disposal::Absent if !lineage::exists(store, db_id).await? => Ok(()),
            Disposal::Disposing => Ok(()),
            Disposal::Absent | Disposal::Undisposed => {
                self.settle_lost_issuer(lost).await?;
                self.admit_loss(lost, Some(dropped)).await.map_err(|error| error.into_anomaly(db_id))
            }
        }
    }

    async fn admit_loss(
        &self, lost: ContinuedLoss, successor_ended: Option<EndedDatabase>,
    ) -> std::result::Result<(), LossReleaseRefusal> {
        let database = lost.database();
        let store = self.storage.store().as_ref();
        let records = CollectionRecords::new(store);
        if !records.has_final_retirement(database).await? {
            let verdict = disposal_evidence::verdict(self, database, Ending::Loss { lost, successor_ended }).await?;
            let Some(plan) = Self::loss_plan(verdict)? else { return Ok(()) };
            self.record_loss_plan(lost, plan, &records).await?;
        }
        self.unlink_lost(database, lost.successor()).await
    }

    fn loss_plan(verdict: DisposalVerdict) -> std::result::Result<Option<rtdb_reclaim::FinalRetirementPlan>, LossReleaseRefusal> {
        match verdict {
            DisposalVerdict::Await(reason) => Err(LossReleaseRefusal::Await(reason)),
            // Only a drop's uncovered range is ever excused.
            DisposalVerdict::RecordUnread(_) => Err(LossReleaseRefusal::Await(rtdb_reclaim::AwaitReason::UncertifiedCoverage)),
            DisposalVerdict::Retire(plan) => Ok(Some(plan)),
            DisposalVerdict::Sweep | DisposalVerdict::Gone(_) => Ok(None),
        }
    }

    async fn record_loss_plan(
        &self, lost: ContinuedLoss, plan: rtdb_reclaim::FinalRetirementPlan, records: &CollectionRecords<'_>,
    ) -> std::result::Result<(), LossReleaseRefusal> {
        // The successor is rooted or has ended, so no birth that is still wanted needs the lost database.
        self.settle_birth_attempts(lost.database()).await?;
        if !super::owed_erase::record_lost_erases(self.storage, lost).await? {
            return Err(LossReleaseRefusal::Await(rtdb_reclaim::AwaitReason::LineageHoldsRemain));
        }
        // A birth attempt that ended only just now left the mark open at the settlement before.
        super::owed_erase::settle_lost_issuer(self.storage, lost).await?;
        self.record_disposal(plan.database, DisposalEnd::DeclaredLoss, plan.include_root_objects).await?;
        if let Some(parent) = plan.parent_for_tombstone {
            records.write_tombstone(plan.database, parent, DisposalEnd::DeclaredLoss).await?;
        }
        Ok(())
    }

    /// Takes the link of a lost `database` to its `successor` away, and then the register of its roots.
    async fn unlink_lost(&self, database: Uuid, successor: Uuid) -> std::result::Result<(), LossReleaseRefusal> {
        let store = self.storage.store().as_ref();
        // The successor's published root or terminal disposition settled the birth pin.
        // Its live lineage still protects every ancestor file its roots or retained cuts reach.
        if !lineage::close_edge(store, database, successor).await? {
            // An attempt that is not settled keeps its edge until the edge expires, so the release waits no longer than that.
            self.settle_birth_attempts(database).await?;
            if !lineage::close_edge(store, database, successor).await? {
                return Err(LossReleaseRefusal::Await(rtdb_reclaim::AwaitReason::LineageHoldsRemain));
            }
        }
        self.delete_root_register_with_leases(database).await?;
        Ok(())
    }

    /// The database `db` succeeds as its declared-loss successor, as `db`'s lineage manifest records its birth.
    pub async fn lost_predecessor(&self, db: Uuid) -> Result<Option<Uuid>> {
        Ok(rtdb_unit_store::lineage::lineage(self.storage.store().as_ref(), db).await?.born_of
            .filter(|parent| parent.birth == rtdb_lineage::Birth::DeclaredLoss).map(|parent| parent.database))
    }

    fn next_disposal_pass(&self) -> Timestamp {
        Timestamp(disposal_plan::next_disposal_micros(
            self.storage.options().wall.now().as_micros(),
            micros(self.storage.options().disposal_pace),
        ))
    }

    /// Schedules another disposal pass if the root register is still present.
    async fn disposal_pending(&self, db_id: Uuid) -> Result<Option<Timestamp>> {
        let collection = CollectionRecords::new(self.storage.store().as_ref());
        Ok(collection.read_root_register(db_id).await?.map(|_| self.next_disposal_pass()))
    }

    async fn has_lineage_holds(&self, database: Uuid) -> Result<bool> {
        let store = self.storage.store().as_ref();
        let manifest = lineage::lineage(store, database).await?;
        let local = disposal_plan::lineage_holds_present(
            manifest.has_live_children(), manifest.has_pending_child_edit(), !manifest.edges.is_empty(), false,
        );
        Ok(local || disposal_plan::lineage_holds_present(false, false, false, self.owes_beside_loss(database).await?))
    }

    /// Whether `successor`, born of a declared loss, holds an erase in its ledger that a fork taken before the loss still
    /// needs. That fork is no child of `successor`, and it finds the ledger only while `successor` stays linked to the lost
    /// database. So the disposal of `successor` ends neither before the erase is archived nor before every such fork ended.
    ///
    /// A ledger that lost an entry or its mark is no answer, so it holds the disposal too, and each pass says so. `successor` has
    /// ended, so nobody puts the mark back, and nobody can show that the files of such a fork were masked. The wait then ends
    /// with the last of these forks. A ledger that was lost with its mark, before the end, looks like one that never held an erase.
    async fn owes_beside_loss(&self, successor: Uuid) -> Result<bool> {
        let store = self.storage.store().as_ref();
        if !lineage::read_beside_loss(store, successor).await? { return Ok(false); }
        let active = self.storage.active_erases(successor).await?;
        Ok(!active.listed.is_empty() || active.short.is_some())
    }

    /// Asks for a reader of each of `patches`, which erases of the ended `issuer` stored. A declared loss's successor patches
    /// the files of forks taken before the loss, which are no children of its own. Such a fork follows its patches only while
    /// it stays linked to the lost database, and a kept patch keeps it linked: the disposal is complete, and the link removed,
    /// only once no patch is left. Each question reads its members itself. A patch whose readers cannot be read counts as read.
    async fn unread_patches(&self, family: &mut Reachability<'_>, issuer: Uuid, patches: Vec<ObjectKey>) -> Result<PatchReaders> {
        let mut found = PatchReaders { unread: BTreeSet::new(), read: false };
        for patch in patches {
            match family.erase_reader(issuer, &patch).await {
                Ok(Reader::Found(_)) => { found.read = true; }
                Ok(Reader::Absent(_)) => { found.unread.insert(patch); }
                Err(error) => {
                    tracing::warn!(database = %issuer, object = %patch, code = error.code.name,
                        "Keeping disposed patch because erase reachability could not be proved");
                    found.read = true;
                }
            }
        }
        Ok(found)
    }

    /// Carries out one act of [`end_run`] on `db_id`. An error says nothing of whether a write landed.
    async fn end_act(
        &self, family: &mut Reachability<'_>, db_id: Uuid, act: end_run::Act,
    ) -> Result<end_run::Told<(disposal_evidence::DisposalInventory, BTreeMap<ObjectKey, Vec<Claim>>), Swept, Anomaly>> {
        use end_run::{Act, Told};

        let store = self.storage.store().as_ref();
        Ok(match act {
            Act::Look => {
                let stored = disposal_evidence::patches(store, self.storage.domain_name(), db_id).await?;
                Told::Read(self.unread_patches(family, db_id, stored).await?.read)
            }
            Act::Mark => {
                ending::close(store, db_id, EndMark::Erases).await?;
                Told::Marked
            }
            Act::List => self.end_listing(db_id).await?,
            Act::Settle | Act::Close => Told::Closed(
                crate::progress::EraseProgressRecords::new(store, self.storage.domain_name()).close_issuer_swaps(db_id).await?,
            ),
        })
    }

    async fn end_listing(
        &self, db_id: Uuid,
    ) -> Result<end_run::Told<(disposal_evidence::DisposalInventory, BTreeMap<ObjectKey, Vec<Claim>>), Swept, Anomaly>> {
        use end_run::Told;
        let store = self.storage.store().as_ref();
        let inventory = disposal_evidence::inventory(store, self.storage.domain_name(), db_id).await?;
        // Read after inventory. Only collect_orphans may release a leased swap claim.
        // Keep progress until it can no longer be needed to close an orphan's targets.
        let outstanding = CollectionRecords::new(store).claims(db_id).await?;
        if let Some(object) = leased_swap_object(&outstanding) {
            return Ok(Told::Waits(self.waits_for_uploads(db_id, object, outstanding.len())));
        }
        Ok(Told::Listed((inventory, outstanding)))
    }

    async fn sweep_disposed(&self, family: &mut Reachability<'_>, db_id: Uuid) -> Result<Swept> {
        let store = self.storage.store().as_ref();
        // A descendant can read the erase ledger, the progress and the patches through the lineage's live fork edges. A birth
        // attempt that outlived its edge can still link one, so the database is closed to children before the first of these
        // objects goes.
        let linked = self.has_lineage_holds(db_id).await? || !lineage::close_to_children(store, db_id).await?;
        // A fork beside a declared loss is not linked here, and it can read a patch. Then its family still follows the ledger,
        // and a new fork of it writes the punctures that it logged there. So the mark waits for the last such reader. Where a fork
        // stands beside a loss, every erase is retired here (`owes_beside_loss`), so no new swap starts, and [`end_run`] closes
        // the ones that were left over and asks for a reader once more before it writes the mark.
        let mut ledger_kept = linked || {
            let stored = disposal_evidence::patches(store, self.storage.domain_name(), db_id).await?;
            self.unread_patches(family, db_id, stored).await?.read
        };
        // The ledger and the progress are all that a receipt can be made from, so each erase gets its last word before they go.
        // One that waits keeps both, and everything else is swept meanwhile, since its end is part of the evidence.
        ledger_kept |= self.erases_wait(db_id, ledger_kept).await?;
        self.end_and_list(family, db_id, linked, ledger_kept).await
    }

    async fn end_and_list(
        &self, family: &mut Reachability<'_>, db_id: Uuid, linked: bool, ledger_kept: bool,
    ) -> Result<Swept> {
        // The jobs, the ledger and the progress end by the mark before anything is listed, so whatever one of them stores later is
        // in the lists below.
        let Ok((end, _)) = rtdb_effects::plan::drive(rtdb_effects::plan::lent(end_run::begin(ledger_kept), &mut *family), |(act, family)| async move {
            let told = self.end_act(&mut *family, db_id, act).await.unwrap_or_else(end_run::Told::Failed);
            Ok::<_, std::convert::Infallible>((told, family))
        }).await;
        let ((inventory, outstanding), marked) = match end {
            Ok(listed) => listed,
            Err(unfinished) => return Self::unfinished_sweep(unfinished),
        };
        self.sweep_inventory(family, db_id, inventory, outstanding, linked, !marked).await
    }

    fn unfinished_sweep(unfinished: end_run::Unfinished<Swept, Anomaly>) -> Result<Swept> {
        match unfinished {
            end_run::Unfinished::Waits(swept) => Ok(swept),
            end_run::Unfinished::Unclosed => Ok(Swept { deleted: 0, gone: false, condemned: None, incidents: Vec::new() }),
            end_run::Unfinished::Failed(error) => Err(error),
            end_run::Unfinished::Unsettled => Err(Anomaly::from_code(
                crate::errors::ERASE_JOB, "An answer of the disposal belongs to another act",
            )),
        }
    }

    async fn sweep_inventory(
        &self, family: &mut Reachability<'_>, db_id: Uuid, inventory: disposal_evidence::DisposalInventory,
        outstanding: BTreeMap<ObjectKey, Vec<Claim>>, linked: bool, mut ledger_kept: bool,
    ) -> Result<Swept> {
        if let Some(wait) = self.outstanding_send(db_id, &outstanding)? { return Ok(wait); }
        drop(outstanding);
        let mut listed = inventory.objects_and_claims;
        let after_objects = listed.len();
        let mut unread = BTreeSet::new();
        if !linked {
            // This only selects the patches, which are asked again after their probe.
            let after_mark = self.unread_patches(family, db_id, inventory.ledger).await?;
            ledger_kept |= after_mark.read;
            unread = after_mark.unread;
            if !ledger_kept { listed.extend(inventory.progress); }
        }
        // Keep patches between objects and progress while borrowing their names from the membership set.
        let (objects, progress) = listed.split_at(after_objects);
        let patches = &unread;
        let mut listed: Vec<_> = objects.iter().chain(patches).chain(progress).collect();
        // A root object goes before the files it names, here as in every other deletion: a crash leaves no listed root
        // whose files are missing. One that stays without a proof that a live database reads it keeps every file.
        roots_first(db_id, &mut listed);
        self.sweep_listed(family, db_id, listed, patches, ledger_kept).await
    }

    fn outstanding_send(&self, db_id: Uuid, outstanding: &BTreeMap<ObjectKey, Vec<Claim>>) -> Result<Option<Swept>> {
        // An unresolved create may have only a claim and no listed bytes.
        // Leave its authority with orphan settlement until the send resolves.
        for key in outstanding.keys() {
            if rtdb_unit_contract::unit_name::KeyFamily::of(key)?.requires_close() {
                return Ok(Some(self.waits_for_uploads(db_id, key, outstanding.len())));
            }
        }
        Ok(None)
    }

    async fn sweep_listed<'a>(
        &self, family: &mut Reachability<'_>, db_id: Uuid, mut listed: Vec<&'a ObjectKey>, patches: &'a BTreeSet<ObjectKey>, ledger_kept: bool,
    ) -> Result<Swept> {
        let mut work = self.begin_sweep(db_id, &mut listed, patches, ledger_kept).await?;
        for together in listed.chunks(PROBED_TOGETHER) {
            // After a deletion, so that every pass gets on. The rest stays listed, so the disposal is not complete.
            if pass_step::has_begun(work.count) && rtdb_effects::act::stops() {
                work.kept = true;
                break;
            }
            self.sweep_chunk(family, db_id, together, &mut work).await?;
        }
        self.finish_sweep(family, db_id, work).await
    }

    async fn begin_sweep<'a>(
        &self, db_id: Uuid, listed: &mut Vec<&'a ObjectKey>, patches: &'a BTreeSet<ObjectKey>, ledger_kept: bool,
    ) -> Result<SweepWork<'a>> {
        let (seals, damaged) = self.read_seals(listed.iter().copied()).await?;
        self.report_unsettled(db_id, damaged.iter().copied());
        listed.retain(|key| !damaged.contains(*key));
        Ok(SweepWork {
            patches, seals, batch: RetirementBatch::new(db_id), count: 0, root_remains: false, reached: Vec::new(),
            kept: collection_step::begins_kept(ledger_kept, damaged.len()),
        })
    }

    async fn finish_sweep(&self, family: &mut Reachability<'_>, db_id: Uuid, work: SweepWork<'_>) -> Result<Swept> {
        let collection = CollectionRecords::new(self.storage.store().as_ref());
        let SweepWork { batch, kept, count, reached, .. } = work;
        self.puncture_retired(family, batch).await?;
        let registered = !kept && collection.read_root_register(db_id).await?.is_some();
        let gone = collection_w32_step::is_swept(kept, registered);
        let (condemned, incidents) = self.condemned_kept(family, db_id, reached).await?;
        Ok(Swept { deleted: count, gone, condemned, incidents })
    }

    async fn sweep_chunk(
        &self, family: &mut Reachability<'_>, db_id: Uuid, together: &[&ObjectKey], work: &mut SweepWork<'_>,
    ) -> Result<()> {
        let store = self.storage.store().as_ref();
        let collection = CollectionRecords::new(store);
        let probed = Self::probe_chunk(store, together).await?;
        // This one reading follows every probe above, so it serves each of these names, and `close_after` refuses one
        // that is older than its probe. The claims go first, because a root takes over from a claim.
        let current_claims = collection.claims_listing(db_id).await?;
        let no_claims = current_claims.with(Claims::default());
        family.refresh(db_id).await?;
        let ended = Dated::read(collection.is_disposed(db_id)).await?;
        if !*ended {
            return Err(Anomaly::from_code(crate::errors::DISPOSED_MARK_LOST, "A disposed database id is no longer marked disposed"));
        }
        for (key, probe) in probed {
            let claimed = current_claims.contains_key(key);
            self.sweep_key(family, db_id, key, probe, claimed, &no_claims, &ended, work).await?;
        }
        Ok(())
    }

    async fn probe_chunk<'a>(
        store: &UnitStore, chunk: &[&'a ObjectKey],
    ) -> Result<Vec<(&'a ObjectKey, Option<RetirementProbe>)>> {
        let together = chunk.iter().copied();
        let mut probed = Vec::with_capacity(together.len());
        for key in together {
            let probe = if rtdb_unit_contract::unit_name::KeyFamily::of(key)?.requires_close() {
                Some(RetirementProbe::begin(store, key).await?)
            } else {
                None
            };
            probed.push((key, probe));
        }
        Ok(probed)
    }

    async fn sweep_key(
        &self, family: &mut Reachability<'_>, db_id: Uuid, key: &ObjectKey, probe: Option<RetirementProbe>,
        claimed: bool, no_claims: &Listing<Claims>, ended: &Dated<bool>, work: &mut SweepWork<'_>,
    ) -> Result<()> {
        let is_root = durable_roots::root_key_position(db_id, key).is_some();
        if pass_step::claim_blocks_sweep(probe.is_some(), claimed) {
            work.kept = true;
            work.root_remains |= is_root;
            return Ok(());
        }
        let Some(unneeded) = self.sweep_reach(family, db_id, key, no_claims, is_root, work).await? else { return Ok(()) };
        let Some(unneeded) = self.sweep_readers(family, db_id, key, unneeded, work).await? else { return Ok(()) };
        self.close_disposed(family, key, probe, ended, unneeded, is_root, work).await
    }

    async fn sweep_reach(
        &self, family: &mut Reachability<'_>, db_id: Uuid, key: &ObjectKey, no_claims: &Listing<Claims>, is_root: bool,
        work: &mut SweepWork<'_>,
    ) -> Result<Option<rtdb_reclaim::Unneeded>> {
        let decision = match family.decide(db_id, key, None, no_claims, true, ReachReaders::Any).await {
            Ok(decision) => decision,
            Err(error) => {
                tracing::warn!(database = %db_id, object = %key, code = error.code.name,
                    "Keeping disposed object because reachability could not be proved");
                work.kept = true;
                work.root_remains |= is_root;
                return Ok(None);
            }
        };
        Ok(Self::sweep_decision(decision, key, is_root, work))
    }

    fn sweep_decision(
        decision: RemovalDecision, key: &ObjectKey, is_root: bool, work: &mut SweepWork<'_>,
    ) -> Option<rtdb_reclaim::Unneeded> {
        let unneeded = match decision {
            RemovalDecision::Delete(unneeded) if pass_step::may_delete_before_roots(is_root, work.root_remains) => unneeded,
            RemovalDecision::Keep(KeepReason::ReachableBy(_)) => {
                work.kept = true;
                work.reached.push(key.clone());
                return None;
            }
            RemovalDecision::Delete(_) | RemovalDecision::Keep(KeepReason::LiveClaim | KeepReason::UnsettledRetirement | KeepReason::UnknownCoverage) => {
                work.kept = true;
                work.root_remains |= is_root;
                return None;
            }
        };
        Some(unneeded)
    }

    async fn sweep_readers(
        &self, family: &mut Reachability<'_>, db_id: Uuid, key: &ObjectKey, mut unneeded: rtdb_reclaim::Unneeded, work: &mut SweepWork<'_>,
    ) -> Result<Option<rtdb_reclaim::Unneeded>> {
        // The decision walks from this database. A fork beside a declared loss is no member of that walk, and the
        // walk above that asked it came before the probe.
        if work.patches.contains(key) {
            let Some(since) = Self::patch_absence(family, db_id, key).await else {
                work.kept = true;
                return Ok(None);
            };
            unneeded = unneeded.earliest(since);
        }
        if !self.outlives_points(family, db_id, key).await? {
            work.kept = true;
            return Ok(None);
        }
        Ok(Some(unneeded))
    }

    async fn patch_absence(family: &mut Reachability<'_>, db_id: Uuid, key: &ObjectKey) -> Option<ReadSince> {
        match family.erase_reader(db_id, key).await {
            Ok(Reader::Absent(since)) => Some(since),
            Ok(Reader::Found(_)) => None,
            Err(error) => {
                tracing::warn!(database = %db_id, object = %key, code = error.code.name,
                    "Keeping disposed patch because erase reachability could not be proved");
                None
            }
        }
    }

    async fn close_disposed(
        &self, family: &mut Reachability<'_>, key: &ObjectKey, probe: Option<RetirementProbe>, ended: &Dated<bool>,
        unneeded: rtdb_reclaim::Unneeded, is_root: bool, work: &mut SweepWork<'_>,
    ) -> Result<()> {
        let seal = work.seals.get(key).copied();
        let ungated = if let Some(probe) = probe {
            if !self.close_probed(probe, key, unneeded, ended, seal).await? {
                work.kept = true;
                work.root_remains |= is_root;
                return Ok(());
            }
            None
        } else {
            let Some(abandoned) = decide_abandoned(unneeded, ended) else {
                work.kept = true;
                return Ok(());
            };
            Some(abandoned)
        };
        self.puncture_then_delete(family, &mut work.batch, key, seal, &[LeaseScope::Unbounded], ungated).await?;
        work.count += 1;
        Ok(())
    }

    async fn close_probed(
        &self, probe: RetirementProbe, key: &ObjectKey, unneeded: rtdb_reclaim::Unneeded, ended: &Dated<bool>, seal: Option<UnitSeal>,
    ) -> Result<bool> {
        if !probe.close_ended(self.storage.store().as_ref(), unneeded, ended).await? { return Ok(false); }
        Ok(self.seal_of(key).await? == seal)
    }

    /// The sweep of a disposal that deletes nothing yet, because `claims` uploads are not settled, `object` among them. An
    /// operator sees each such pass.
    fn waits_for_uploads(&self, database: Uuid, object: &ObjectKey, claims: usize) -> Swept {
        super::erasure::ErasureIncident::DisposalWaits {
            database, wait: disposal_evidence::UnreadWait::Uploads { object: object.clone(), claims },
        }.raise(self.storage.incidents());
        Swept { deleted: 0, gone: false, condemned: None, incidents: Vec::new() }
    }

    async fn sealed_condemned_keys(&self, db_id: Uuid, keys: Vec<ObjectKey>) -> Result<Vec<ObjectKey>> {
        let mut sealed = Vec::new();
        for key in keys {
            if self.readable_seal(db_id, &key).await?.is_some() { sealed.push(key); }
        }
        Ok(sealed)
    }

    async fn check_condemned_key(
        &self, family: &mut Reachability<'_>, db_id: Uuid, key: ObjectKey,
        lower: Option<rtdb_domain::lapse::WitnessedLower>,
    ) -> Result<(Option<Timestamp>, Option<super::erasure::ErasureIncident>)> {
        let Some(erase_by) = self.reached_deadline(family, db_id, &key).await? else { return Ok((None, None)) };
        if lower.is_none() {
            tracing::warn!(database = %db_id, object = %key,
                "No keeper witness judges whether a condemned file is reached past its erase_by; the next pass judges it");
        }
        let past = collection_step::is_past(lower.map(|lower| lower.as_timestamp().0), erase_by.0);
        let live_reader = if past { family.reader(db_id, &key, ReachReaders::Live).await? } else { None };
        let incident = self.condemned_incident(key, erase_by, past, live_reader);
        Ok((Some(erase_by), incident))
    }

    async fn reached_deadline(&self, family: &mut Reachability<'_>, db_id: Uuid, key: &ObjectKey) -> Result<Option<Timestamp>> {
        if family.reader(db_id, key, ReachReaders::Any).await?.is_none() { return Ok(None); }
        super::erasure::condemned_until(self.storage.store().as_ref(), self.storage.units(), self.storage.domain_name(), key).await
    }

    fn condemned_incident(
        &self, key: ObjectKey, erase_by: Timestamp, past: bool, live_reader: Option<Uuid>,
    ) -> Option<super::erasure::ErasureIncident> {
        match (disposal_plan::judge_condemned_deadline(true, true, past, live_reader.is_some()), live_reader) {
            (disposal_plan::CondemnedVerdict::IncidentAndRecord, Some(reader)) => {
                let incident = super::erasure::ErasureIncident::ReachedPastDeadline { object: key, erase_by, reader };
                incident.raise(self.storage.incidents());
                Some(incident)
            }
            (disposal_plan::CondemnedVerdict::IncidentAndRecord, None)
            | (disposal_plan::CondemnedVerdict::Ignore | disposal_plan::CondemnedVerdict::RecordOnly, _) => None,
        }
    }

    /// Of `keys`, which the disposed `db_id` keeps for the live databases that reach them, the earliest `erase_by` of an
    /// erase that condemned one, and a raised [`super::erasure::ErasureIncident::ReachedPastDeadline`] for each a live database
    /// still reaches past it.
    async fn condemned_kept(&self, family: &mut Reachability<'_>, db_id: Uuid, keys: Vec<ObjectKey>)
        -> Result<(Option<Timestamp>, Vec<super::erasure::ErasureIncident>)>
    {
        let (mut condemned, mut incidents) = (None::<Timestamp>, Vec::new());
        let sealed = self.sealed_condemned_keys(db_id, keys).await?;
        if sealed.is_empty() { return Ok((condemned, incidents)); }
        // The time is read before the family, so a reader found past a deadline did read the file past it. With no witness
        // nothing is judged past its deadline: the file is kept, so the next pass, which runs by the earliest `erase_by`,
        // judges it again.
        let lower = self.witnessed_lower(db_id).await;
        family.refresh(db_id).await?;
        for key in sealed {
            let (erase_by, incident) = self.check_condemned_key(family, db_id, key, lower).await?;
            if let Some(erase_by) = erase_by {
                condemned = Some(Timestamp(disposal_plan::earliest_timestamp(condemned.map(|at| at.0), erase_by.0)));
            }
            incidents.extend(incident);
        }
        Ok((condemned, incidents))
    }

    /// Unlinks a swept leaf. The tombstone retains its parent for a retry of the predecessor's collection.
    pub(crate) async fn forget_ended(&self, db_id: Uuid) -> Result<(usize, DisposalProgress)> {
        let store = self.storage.store().as_ref();
        let collection = CollectionRecords::new(store);
        let tombstones = collection.tombstones(db_id).await?;
        let Some(tombstone) = tombstones.first() else { return Ok((0, self.disposal_progress(db_id).await?)) };
        let condemned = match disposal_evidence::verdict(self, db_id, Ending::Recorded).await? {
            DisposalVerdict::Gone(condemned) => condemned,
            DisposalVerdict::Await(_) | DisposalVerdict::RecordUnread(_) | DisposalVerdict::Retire(_) | DisposalVerdict::Sweep =>
                return Ok((0, DisposalProgress::Remaining { until: self.next_disposal_pass() })),
        };
        // Asked before the first step that a later pass could not repeat with the keys.
        let retirement = series_retirement(self.retirement)?;
        refuse_owner_references(store, db_id).await?;
        let reference = lineage::incoming_birth_catalog(store, db_id).await?;
        let parent = tombstone.parent();
        if !self.unlink_child(db_id, parent).await? {
            return Ok((0, DisposalProgress::Remaining { until: self.next_disposal_pass() }));
        }
        let rooted = self.destroy_ended_series(db_id, parent, reference, retirement, condemned).await?;
        self.finish_ending(db_id, tombstones, rooted, parent).await
    }

    async fn unlink_child(&self, db_id: Uuid, parent: Option<Uuid>) -> Result<bool> {
        let store = self.storage.store().as_ref();
        if let Some(parent) = parent {
            lineage::hold_disposing_child(store, parent, db_id).await?;
            if !lineage::forget_child(store, parent, db_id).await? {
                return Ok(false);
            }
            lineage::close_edge(store, parent, db_id).await?;
        }
        // The verdict read the lineage before this. A birth attempt that outlived its edge could still have linked a child
        // since, which nothing may do once the keys go.
        lineage::spend(store, db_id).await
    }

    async fn destroy_ended_series(
        &self, db_id: Uuid, parent: Option<Uuid>, reference: Option<(Uuid, (u64, [u8; 32]))>,
        retirement: &rtdb_keys::KeyRetirement, condemned: rtdb_reclaim::CondemnedSeries,
    ) -> Result<Option<Uuid>> {
        let store = self.storage.store().as_ref();
        // The family's last member here: its founder, or a regional replacement that inherited a family founded elsewhere.
        // Asked once this id is spent, so of two members that end together the later one finds itself the last.
        let rooted = match parent {
            None => self.last_root(db_id).await?,
            Some(_) => None,
        };
        let last_member = rooted.is_some();
        if !last_member {
            birth_records::forget_birth(store, db_id).await?;
        }
        if let Some((owner, _)) = reference {
            lineage::release_birth_root(store, owner, db_id).await?;
        }
        let db_keys = rtdb_keys::database_keys::DatabaseKeys::new(
            Arc::clone(self.storage.keys()),
            db_id,
            rtdb_catalog::page_names::database_id(db_id),
        );
        db_keys.destroy_series(retirement, condemned).await?;
        Ok(rooted)
    }

    async fn finish_ending(
        &self, db_id: Uuid, tombstones: Vec<Tombstone>, rooted: Option<Uuid>, parent: Option<Uuid>,
    ) -> Result<(usize, DisposalProgress)> {
        let Some(tombstone) = tombstones.first() else { return Ok((0, self.disposal_progress(db_id).await?)) };
        let lost_predecessor = self.lost_predecessor(db_id).await?;
        let (deleted, waiting) = self.collect_predecessor(lost_predecessor).await?;
        if waiting || !self.complete_log(db_id, tombstone).await? {
            return Ok((deleted, DisposalProgress::Remaining { until: self.next_disposal_pass() }));
        }
        self.finish_family(db_id, tombstones, rooted, parent, lost_predecessor, deleted).await
    }

    async fn collect_predecessor(&self, lost_predecessor: Option<Uuid>) -> Result<(usize, bool)> {
        let store = self.storage.store().as_ref();
        let collection = CollectionRecords::new(store);
        let Some(parent) = lost_predecessor else { return Ok((0, false)) };
        if !Self::parent_retiring(&collection, parent).await? { return Ok((0, false)); }
        let deleted = Box::pin(self.collect_after_head(parent, true, None)).await?.deleted;
        let pending = !lineage::lineage(store, parent).await?.has_live_children()
            && Self::parent_retiring(&collection, parent).await?;
        Ok((deleted, pending))
    }

    async fn parent_retiring(collection: &CollectionRecords<'_>, parent: Uuid) -> Result<bool> {
        Ok(collection.has_final_retirement(parent).await? || collection.is_disposed(parent).await?)
    }

    async fn complete_log(&self, db_id: Uuid, tombstone: &Tombstone) -> Result<bool> {
        let collection = CollectionRecords::new(self.storage.store().as_ref());
        // The records that go below are the last thing that leads a pass to the log, so they stay until nothing of it is left.
        // The completion is prepared as soon as nobody can read the log any more, also while a keeper is silent.
        let (completed, log_gone) = match tombstone.ending() {
            DisposalEnd::DeclaredLoss => {
                let settled = self.lost_log_settled(db_id).await?;
                if let Some((end, log_deadline)) = settled {
                    collection.prepare_declared_loss_completion(db_id, end, log_deadline).await?;
                }
                (settled.is_some(), collection.log_retirement(db_id).await?.is_gone())
            }
            ending => {
                let gone = ending == DisposalEnd::Unborn || disposed_log::retire(&collection, Some(self.time.as_ref()), db_id, tombstone).await?;
                (collection.prepare_disposal_completion(tombstone).await?, gone)
            }
        };
        Ok(collection_w50_step::log_complete(completed, log_gone))
    }

    async fn finish_family(
        &self, db_id: Uuid, tombstones: Vec<Tombstone>, rooted: Option<Uuid>,
        parent: Option<Uuid>, lost_predecessor: Option<Uuid>, deleted: usize,
    ) -> Result<(usize, DisposalProgress)> {
        let family = match rooted {
            None => None,
            Some(founder) => match self.condemn_family(db_id, founder).await? {
                Ok(condemned) => Some(condemned),
                Err(FamilyWait::Until(until)) => return Ok((deleted, DisposalProgress::Remaining { until })),
                // It was imported while this disposal waited. Its own disposal asks again.
                Err(FamilyWait::Member) => None,
            },
        };
        self.unlink_family(db_id, rooted.is_some(), family, parent, tombstones).await?;
        let progress = self.disposal_progress(db_id).await?;
        let extra = self.release_child(db_id, parent, lost_predecessor).await?;
        Ok((deleted + extra, progress))
    }

    async fn unlink_family(
        &self, db_id: Uuid, last_member: bool, family: Option<CondemnedFamily>, parent: Option<Uuid>, tombstones: Vec<Tombstone>,
    ) -> Result<()> {
        let store = self.storage.store().as_ref();
        let collection = CollectionRecords::new(store);
        lineage::remove(store, db_id).await?;
        if let Some(condemned) = family {
            // The root's birth record lets a retry find this step until the secret and slot are both gone.
            birth_records::destroy_last_member(store, self.storage.families(), condemned).await?;
        }
        if last_member { birth_records::forget_birth(store, db_id).await?; }
        if let Some(parent) = parent {
            collection.forget_left_child(parent, db_id).await?;
        } else {
            collection.forget_tombstones(tombstones).await?;
        }
        Ok(())
    }

    async fn release_child(
        &self, db_id: Uuid, parent: Option<Uuid>, lost_predecessor: Option<Uuid>,
    ) -> Result<usize> {
        let collection = CollectionRecords::new(self.storage.store().as_ref());
        let Some(parent) = parent else { return Ok(0) };
        if !collection.release_disposed_child(parent, db_id, self.storage.object_retirement()).await? { return Ok(0); }
        if lost_predecessor == Some(parent) { return Ok(0); }
        if !Self::parent_retiring(&collection, parent).await? { return Ok(0); }
        Ok(Box::pin(self.collect_after_head(parent, true, None)).await?.deleted)
    }

    /// The family that `database` roots in this storage domain, if it is the last to do so. Several databases of one family
    /// can be imported from a lost region, and all of them and their forks read under the one key that was adopted. Each
    /// has spent its id before it asks, so of two that end together at least one finds itself the last.
    async fn last_root(&self, database: Uuid) -> Result<Option<Uuid>> {
        let store = self.storage.store().as_ref();
        let Some(founder) = birth_records::family_root(store, database).await? else { return Ok(None) };
        if collection_w32_step::is_founder(founder.as_u128(), database.as_u128()) { return Ok(Some(founder)); }
        self.last_imported_root(database, founder).await
    }

    async fn last_imported_root(&self, database: Uuid, founder: Uuid) -> Result<Option<Uuid>> {
        let seen = Dated::read(self.other_members(database, founder)).await?;
        match OtherMember::judge(&seen.members, seen.whole, seen.since()) {
            OtherMember::Nobody(_) => Ok(Some(founder)),
            OtherMember::Stands => Ok(None),
            OtherMember::NotKnown => Err(Anomaly::from_code(Kind::Busy(BusyKind::Busy).code(), format!(
                "Nobody can tell whether the family of {founder} has another member here than {database}, so its key stays and the disposal is repeated"))),
        }
    }

    /// The members of the family of `founder` here but for `database`, for [`OtherMember::judge`]. One counts until its id is spent:
    /// before that a branch can still join it, also while its disposal is under way. An operator is told of each that lost its birth
    /// record.
    async fn other_members(&self, database: Uuid, founder: Uuid) -> Result<FamilySeen> {
        let store = self.storage.store().as_ref();
        let listed = lineage::descendants(store, founder).await?;
        let mut members = Vec::new();
        for &member in listed.iter().filter(|member| collection_w32_step::is_other(member.as_u128(), database.as_u128())) {
            let seen = lineage::member_seen(store, member).await?;
            if disposal_plan::member_missing_birth_record(seen.spent, seen.recorded, seen.rooted, seen.begun) {
                super::erasure::ErasureIncident::BirthRecordLost { database: member, owner: None, record: lineage::LostRecord::BirthRecord }
                    .raise(self.storage.incidents());
            }
            members.push(seen);
        }
        // A member can have joined through one that this walk then found spent. A spent id takes no other, so a list that
        // did not grow is whole.
        Ok(FamilySeen { members, whole: lineage::descendants(store, founder).await? == listed })
    }

    /// The permission to destroy the key of the family of `founder`, whose last member here is `database`. Other databases of
    /// the family can still be imported from a lost region. They need the adopted key, and a destroyed one is never adopted
    /// again. So the members are listed again once a keeper round shows that every image has ended.
    async fn condemn_family(&self, database: Uuid, founder: Uuid) -> Result<std::result::Result<CondemnedFamily, FamilyWait>> {
        let evidence = if collection_w32_step::is_founder(founder.as_u128(), database.as_u128()) {
            FamilyEvidence::FoundedHere
        } else {
            match self.imported_evidence(database, founder).await? {
                Ok(evidence) => evidence,
                Err(wait) => return Ok(Err(wait)),
            }
        };
        Ok(CondemnedFamily::decide(rtdb_storage_encoding::coord::DatabaseId::from_uuid(database), evidence).map_err(|kept| match kept {
            FamilyKept::Members => FamilyWait::Member,
            FamilyKept::ImportsOpen | FamilyKept::ListedEarly | FamilyKept::NotKnown => FamilyWait::Until(self.next_disposal_pass()),
        }))
    }

    async fn imported_evidence(&self, database: Uuid, founder: Uuid) -> Result<std::result::Result<FamilyEvidence, FamilyWait>> {
        let regions = birth_records::replaced_regions(self.storage.store().as_ref(), database).await?;
        // An imported family always names a region.
        let Some(images_end) = regions.images_end() else {
            return Err(Anomaly::from_code(rtdb_unit_contract::errors::BIRTH_RECORD, format!("The imported family of {founder} names no lost region")));
        };
        let window = ImportWindow::until(images_end);
        let now = Dated::read(self.time.observe()).await?;
        if !window.has_ended(now.lower(), now.upper()) {
            return Ok(Err(FamilyWait::Until(Timestamp(collection_step::later_of(images_end.0, self.next_disposal_pass().0)))));
        }
        let seen = Dated::read(self.other_members(database, founder)).await?;
        let others = OtherMember::judge(&seen.members, seen.whole, seen.since());
        Ok(Ok(FamilyEvidence::Imported {
            founder: rtdb_storage_encoding::coord::DatabaseId::from_uuid(founder), window,
            lower: now.lower(), upper: now.upper(), judged: now.answered(), others,
        }))
    }

    /// The pages and published files each root reaches.
    async fn reach(&self, roots: &[DbRoot], reachable: &mut BTreeSet<ObjectKey>) -> Result<()> {
        reach_catalogs_in(self.storage, roots, reachable).await
    }

    /// Counts retirement records and claims for one database and audits its own storage prefixes.
    async fn audit(&self, db: Uuid) -> Result<Audit> {
        let store = self.storage.store().as_ref();
        let collection = CollectionRecords::new(store);
        let mut audit = Audit { members: BTreeSet::from([db]), ..Audit::default() };
        let (records, retired) = Self::audit_retirements(&collection, db).await?;
        if let Some(retirements) = pass_step::audited(records) { audit.retirements.insert(db, retirements); }
        let claims = collection.claimed_objects(db).await?.into_value();
        if let Some(claims) = pass_step::audited(claims.len()) { audit.tagged.insert(db, claims); }
        let mut allocations = BTreeSet::new();
        for prefix in claims.iter().filter_map(allocation_prefix) {
            if !allocations.contains(prefix) { allocations.insert(prefix.to_owned()); }
        }
        audit.retained_candidate_bytes = retained_candidate_bytes(store, candidate_keys(retired, claims)).await;
        audit.disposed = usize::from(collection.is_disposed(db).await?);
        (audit.strays, audit.unreadable) = self.strays(db, allocations).await?;
        Ok(audit)
    }

    /// Once the estimate is unknown the audit still counts and validates every record.
    async fn audit_retirements(
        collection: &CollectionRecords<'_>, db: Uuid,
    ) -> Result<(usize, Option<BTreeSet<ObjectKey>>)> {
        let records = collection.retirement_records(db).await?;
        futures::pin_mut!(records);
        let (mut count, mut keys) = (0, Some(BTreeSet::new()));
        while let Some(record) = records.next().await {
            let (_, record) = record?;
            count += 1;
            let retired = record.retired.into_iter().filter_map(|object| {
                collection_w50_step::audit_candidate(record.added.contains(&object), object)
            });
            keys = candidate_keys(keys, retired.map(|object| object.into_key()));
        }
        Ok((count, keys))
    }

    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    pub async fn audit_for_test(&self, db: Uuid) -> Result<Audit> {
        self.audit(db).await
    }

    async fn walk_audit_roots(
        &self, roots: impl Iterator<Item = CatalogRoot> + Send, mut visit: impl FnMut(ObjectKey) + Send,
        cache: &Arc<PageCache>, names_cache: &mut BTreeMap<Uuid, rtdb_keys::lineage::ObjectNameKey>,
    ) -> BTreeSet<Uuid> {
        let mut unreadable = BTreeSet::new();
        for (db, through, digest) in roots {
            if reach_catalogs_with_cache(self.storage, &[db_root(db, through, digest)], &mut visit, cache, names_cache).await.is_err() {
                unreadable.insert(db);
            }
        }
        unreadable
    }

    async fn list_audit_candidates(
        store: &UnitStore, prefixes: BTreeSet<String>, reach: &BTreeSet<ObjectKey>,
    ) -> Result<BTreeSet<ObjectKey>> {
        let mut candidates = BTreeSet::new();
        for prefix in prefixes {
            candidates = fold_inventory_names(store, &ObjectKey::new(prefix)?, candidates, |keys, key| {
                if disposal_plan::stray_candidate_kept(false, reach.contains(&key)) { keys.insert(key); }
                Ok(())
            }).await?.into_value();
        }
        Ok(candidates)
    }

    async fn present_strays(store: &UnitStore, candidates: BTreeSet<ObjectKey>) -> Result<Vec<ObjectKey>> {
        let mut strays = Vec::new();
        for key in candidates {
            if Self::stored_or_damaged(store, &key).await? { strays.push(key); }
        }
        Ok(strays)
    }

    async fn stored_or_damaged(store: &UnitStore, key: &ObjectKey) -> Result<bool> {
        let (present, missing) = match store.head_fresh(key).await {
            Ok(_) | Err(StorageError::InvalidRange { .. } | StorageError::CorruptUnit { .. }) => (true, false),
            Err(StorageError::MissingObject(_)) => (false, true),
            Err(error) => return Err(error.into()),
        };
        Ok(matches!(disposal_plan::judge_stray_head(present, missing), disposal_plan::StrayHeadVerdict::Present))
    }

    async fn filter_unwalked_strays(
        &self, roots: &BTreeSet<CatalogRoot>, candidates: &mut BTreeSet<ObjectKey>, walked: &BTreeSet<CatalogRoot>,
        cache: &Arc<PageCache>, names_cache: &mut BTreeMap<Uuid, rtdb_keys::lineage::ObjectNameKey>,
    ) -> BTreeSet<Uuid> {
        if candidates.is_empty() { return BTreeSet::new(); }
        let remaining = roots.difference(walked).copied();
        self.walk_audit_roots(remaining, |key| { candidates.remove(&key); }, cache, names_cache).await
    }

    /// Looks for strays under the database's page prefix and allocations identified by its own upload tags.
    async fn strays(&self, db: Uuid, mut prefixes: BTreeSet<String>) -> Result<(Vec<ObjectKey>, BTreeSet<Uuid>)> {
        let store = self.storage.store().as_ref();
        let members = BTreeSet::from([db]);
        let (roots, unreadable) = self.accounted(&members, &mut BTreeSet::new()).await;
        if !unreadable.is_empty() { return Ok((Vec::new(), unreadable)); }
        let (cache, mut names_cache) = (crate::storage::page_cache(self.storage.options()), BTreeMap::new());
        let mut reach = BTreeSet::new();
        let unreadable = self.walk_audit_roots(roots.iter().copied(), |key| { reach.insert(key); }, &cache, &mut names_cache).await;
        if !unreadable.is_empty() { return Ok((Vec::new(), unreadable)); }
        prefixes.insert(page_directory(database_id(db))?.to_string());
        let candidates = Self::list_audit_candidates(store, prefixes, &reach).await?;
        drop(reach);
        self.confirm_strays(store, &members, candidates, &roots, &cache, &mut names_cache).await
    }

    async fn confirm_strays(
        &self, store: &UnitStore, members: &BTreeSet<Uuid>, mut candidates: BTreeSet<ObjectKey>,
        walked: &BTreeSet<CatalogRoot>, cache: &Arc<PageCache>, names_cache: &mut BTreeMap<Uuid, rtdb_keys::lineage::ObjectNameKey>,
    ) -> Result<(Vec<ObjectKey>, BTreeSet<Uuid>)> {
        let (roots, unreadable) = self.accounted(members, &mut candidates).await;
        if !unreadable.is_empty() { return Ok((Vec::new(), unreadable)); }
        let unreadable = self.filter_unwalked_strays(&roots, &mut candidates, walked, cache, names_cache).await;
        if !unreadable.is_empty() { return Ok((Vec::new(), unreadable)); }
        Ok((Self::present_strays(store, candidates).await?, BTreeSet::new()))
    }

    async fn account_root_pages(probes: &BranchProbes<'_>, root: CatalogRoot, candidates: &mut BTreeSet<ObjectKey>) -> Result<()> {
        let pages = probes.pages(root).await?;
        futures::pin_mut!(pages);
        while let Some(page) = pages.next().await {
            let Some(page) = Self::accountable_page(page)? else { break };
            candidates.remove(&page);
        }
        Ok(())
    }

    fn accountable_page(page: Result<ObjectKey>) -> Result<Option<ObjectKey>> {
        match page {
            Ok(key) => Ok(Some(key)),
            // A page went, so no root reads this catalog, and a record names each page that is left.
            Err(error) if birth_page_went(&error) => Ok(None),
            Err(error) => Err(error),
        }
    }

    async fn accounted_birth_pages(&self, db: Uuid, candidates: &mut BTreeSet<ObjectKey>) -> Result<()> {
        let probes = BranchProbes::new(self.storage);
        let (mut walk, mut probed_roots) = (lineage::BirthWalk::begin(), BTreeSet::new());
        while let Some(page) = probes.outgoing_page(db, &mut walk).await? {
            Self::account_birth_batch(&probes, page, &mut probed_roots, candidates).await?;
        }
        Ok(())
    }

    async fn account_birth_batch(
        probes: &BranchProbes<'_>, page: Vec<(Uuid, Option<CatalogRoot>)>, probed_roots: &mut BTreeSet<CatalogRoot>,
        candidates: &mut BTreeSet<ObjectKey>,
    ) -> Result<()> {
        for (child, root) in page {
            // What a child reads that lost its register is not known, so nothing here is called unaccounted for.
            let Some(root) = root else {
                return Err(Anomaly::from_code(rtdb_unit_contract::errors::LINEAGE_REGISTER_LOST,
                    format!("No record names the catalog that {child} was born on")));
            };
            if !probed_roots.insert(root) { continue; }
            Self::account_root_pages(probes, root, candidates).await?;
        }
        Ok(())
    }

    async fn accounted_for_member(&self, db: Uuid, candidates: &mut BTreeSet<ObjectKey>, roots: &mut BTreeSet<CatalogRoot>) -> Result<()> {
        let store = self.storage.store().as_ref();
        let collection = CollectionRecords::new(store);
        self.accounted_objects(db, candidates).await?;
        roots.extend(current_roots_unbounded(store, db, collection.is_disposed(db).await?).await?.cut.live);
        self.accounted_birth_pages(db, candidates).await
    }

    /// Remove accounted candidates while reading the current roots.
    /// The pre-listing walk checks the same evidence with no candidates yet.
    /// Any unreadable member invalidates the entire remainder.
    async fn accounted(
        &self, members: &BTreeSet<Uuid>, candidates: &mut BTreeSet<ObjectKey>,
    ) -> (BTreeSet<CatalogRoot>, BTreeSet<Uuid>) {
        let (mut roots, mut unreadable) = (BTreeSet::new(), BTreeSet::new());
        for db in members.iter().copied() {
            if self.accounted_for_member(db, candidates, &mut roots).await.is_err() {
                unreadable.insert(db);
            }
        }
        (roots, unreadable)
    }
}

/// Bound fresh provider reads independently of the size of the backlog.
/// A retry can find a missing object after deletion but before record settlement.
async fn retained_candidate_bytes(store: &UnitStore, keys: Option<BTreeSet<ObjectKey>>) -> Option<u64> {
    let mut total = 0_u64;
    for key in keys? {
        total = ring_step::accumulate_candidate_bytes(total, candidate_size(store, &key).await?)?;
    }
    Some(total)
}

fn candidate_keys(prior: Option<BTreeSet<ObjectKey>>, keys: impl IntoIterator<Item = ObjectKey>) -> Option<BTreeSet<ObjectKey>> {
    const MAX_PROBES: usize = 256;
    let mut seen = prior?;
    for key in keys {
        seen.insert(key);
        if !ring_step::probe_bytes_within_limit(seen.len(), MAX_PROBES) { return None; }
    }
    Some(seen)
}

async fn candidate_size(store: &UnitStore, key: &ObjectKey) -> Option<u64> {
    match store.physical_size(key).await {
        Ok(bytes) => Some(bytes),
        Err(StorageError::MissingObject(_)) => Some(0),
        Err(_) => None,
    }
}

/// Orders a disposed `db`'s objects for deletion: its root objects, then what they name.
/// Classify once in listing order and buffer only the roots.
fn roots_first(db: Uuid, keys: &mut Vec<&ObjectKey>) {
    if keys.len() < 2 { return; }
    let prefix = durable_roots::roots_prefix_key(db);
    let mut roots = Vec::new();
    keys.retain(|key| {
        if prefix.as_ref().is_ok_and(|directory| !key.is_under(directory)) { return true; }
        if durable_roots::root_key_position(db, key).is_none() { return true; }
        roots.push(*key);
        false
    });
    let count = roots.len();
    keys.extend(roots);
    keys.rotate_right(count);
}

fn leased_swap_object(outstanding: &BTreeMap<ObjectKey, Vec<Claim>>) -> Option<&ObjectKey> {
    outstanding.iter().find_map(|(key, claims)| claims.iter().any(leased_swap_claim).then_some(key))
}

fn leased_swap_claim(claim: &Claim) -> bool {
    matches!(claim.claimant, Claimant::EraseJob { expires, .. } if ring_step::is_leased_swap_expiry(expires))
}

fn swap_claim_closed(claim: &Claim, closed: &BTreeMap<(Uuid, u64), u64>) -> bool {
    match claim.claimant {
        Claimant::EraseJob { issuer, position, expires } =>
            upload_claim::swaps_closed(expires, closed.get(&(issuer, position)).copied()),
        _ => true,
    }
}

/// The evidence, no newer than `since`, that nothing needs the page `key`. None where something claims or reaches it, or where
/// nobody can tell.
async fn page_unneeded(
    family: &mut Reachability<'_>, db: Uuid, key: &ObjectKey, claims: &BTreeSet<ObjectKey>, no_claims: &Listing<Claims>,
    ended: bool, since: ReadSince,
) -> Option<rtdb_reclaim::Unneeded> {
    if claims.contains(key) { return None; }
    match family.decide(db, key, None, no_claims, ended, ReachReaders::Any).await {
        Ok(RemovalDecision::Delete(unneeded)) => Some(unneeded.earliest(since)),
        Ok(RemovalDecision::Keep(_)) => None,
        Err(error) => {
            tracing::warn!(database = %db, object = %key, code = error.code.name,
                "Keeping retired-keyring catalog page because reachability could not be proved");
            None
        }
    }
}

/// Takes the `pages` of one current root out of `candidates`. Answers false where none is left or a page cannot be read.
async fn protect_pages(
    db: Uuid, candidates: &mut BTreeSet<ObjectKey>, pages: impl futures::Stream<Item = Result<ObjectKey>> + Send,
) -> bool {
    futures::pin_mut!(pages);
    while let Some(page) = pages.next().await {
        match catalog_candidates::protect(candidates, page.as_ref()) {
            Ok(true) => {}
            Ok(false) => return false,
            Err(error) => {
                tracing::debug!(database = %db, code = error.code.name,
                    "Skipping retired catalog page sweep while a current root is unreadable");
                return false;
            }
        }
    }
    true
}

/// What the claims of `db` and its root objects name, and the place from which both were read.
async fn named_objects(store: &UnitStore, db: Uuid) -> Result<(BTreeSet<ObjectKey>, ReadSince)> {
    let claims = CollectionRecords::new(store).claimed_objects(db).await?;
    let since = claims.since();
    let mut keys = claims.into_value();
    let directory = durable_roots::roots_prefix_key(db)?;
    for key in keys.iter().filter(|key| key.is_under(&directory)) {
        durable_roots::require_root_key(db, key)?;
    }
    let listed = durable_roots::root_keys_listing(store, db).await?;
    let since = since.earliest(listed.since());
    keys.extend(listed.into_value());
    Ok((keys, since))
}

/// One stored claim as the kernel's evidence.
fn claim_evidence(
    claim: &Claim, witnessed_lower: Option<rtdb_domain::lapse::WitnessedLower>, covers: Option<&unrooted_uploads::RootCover>,
) -> ClaimEvidence {
    ClaimEvidence {
        database: claim.db,
        claimant: claimant_kind(claim, witnessed_lower, covers),
        object: claim.object.clone(),
    }
}

fn claimant_kind(
    claim: &Claim, witnessed_lower: Option<rtdb_domain::lapse::WitnessedLower>, covers: Option<&unrooted_uploads::RootCover>,
) -> ClaimantKind {
    match claim.claimant {
        Claimant::WriterEpoch { epoch, .. } => writer_evidence(epoch.0, claim, covers),
        Claimant::LogTail { position, .. } => ClaimantKind::LogTail(position),
        Claimant::Rewrite(job) => ClaimantKind::Rewrite(job),
        Claimant::EraseJob { issuer, position, expires } => ClaimantKind::EraseJob {
            issuer,
            position,
            lapsed: claim_lapsed(expires, witnessed_lower),
        },
    }
}

fn writer_evidence(epoch: u64, claim: &Claim, covers: Option<&unrooted_uploads::RootCover>) -> ClaimantKind {
    ClaimantKind::WriterEpoch {
        epoch,
        fence: covers.and_then(unrooted_uploads::RootCover::fence),
        rooted: covers.is_some_and(|covers| covers.reaches(claim)),
    }
}

fn claim_lapsed(expires: u64, witnessed_lower: Option<rtdb_domain::lapse::WitnessedLower>) -> bool {
    let deadline = Timestamp(ring_step::saturating_micros(u128::from(expires)));
    collection_w50_step::expired_claim(expires, rtdb_domain::lapse::lapsed(deadline, witnessed_lower))
}

/// Renewals of one upload can name its ring and projection many times.
/// Preserve first occurrence order without allocating a set for a single distinct value.
fn distinct_claim_values<T: Copy + Ord>(mut values: impl Iterator<Item = T>) -> impl Iterator<Item = T> {
    let first = values.next();
    let mut others = BTreeSet::new();
    first.into_iter().chain(values.filter(move |value| Some(*value) != first && others.insert(*value)))
}

fn claim_lease_scopes(claims: &[Claim]) -> Vec<LeaseScope> {
    let scopes = claims.iter().map(|claim| {
        // A fork's aligned birth version does not bound its selected source.
        match upload_claim::taken_from(holder(claim.claimant, claim.db)) {
            Some(projected) => LeaseScope::OrphanProjected { projected },
            None => LeaseScope::Unbounded,
        }
    });
    distinct_claim_values(scopes).collect()
}

/// The `~objects/<allocation>` prefix `key` lies under, if it is a published object.
fn allocation_prefix(key: &ObjectKey) -> Option<&str> {
    let mut parts = key.as_str().splitn(3, '/');
    match (parts.next(), parts.next(), parts.next()) {
        (Some(first), Some(allocation), rest) if pass_step::is_allocated(first == OBJECTS, rest.is_some()) => {
            key.as_str().get(..first.len() + 1 + allocation.len())
        }
        _ => None,
    }
}


#[cfg(test)]
mod tests;
