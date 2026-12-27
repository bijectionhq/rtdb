//! A database's lineage manifest, live child index, and one fork edge per child
//! name, written by compare-and-swap before the fork reads the root the child starts from (IDEAL §7 step 1), which a
//! second compare-and-swap records on the edge (SPEC r4 Q13).
//!
//! Collection walks every root an edge names until the edge closes: the parent's newest root when the edge opened,
//! which covers the fork while it is pending, and each root the fork has read since (gc.allium: ForkEdge, T4).
//! A sharing birth records the catalog it inherited as a reverse reference.
//! A collection pass follows the reference when the birth catalog names an object it can retire.

use rtdb_effects::plan::drive;
use rtdb_unit_store::unit_store::UnitStore;
use std::{collections::{BTreeMap, BTreeSet}, convert::Infallible, ops::ControlFlow};

use bytes::Bytes;

use rtdb_unit_store::passthrough::{Passthrough, Register, framed, unframed};
use rtdb_blob::{CreateOutcome, Gathering, Listing, ListingWalk, ReplaceOutcome, Tag};
use rtdb_store::ObjectRead;
use rtdb_blob::{error::Error as StorageError, key::ObjectKey};
use rtdb_value::error::{Anomaly, BusyKind, Kind, Result};
use rtdb_value::{lapse::WitnessedLower, timestamp::Timestamp};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod beside_loss;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod birth_edge;
mod body;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod chain;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod child_edit_run;
mod fork_retention;
pub mod fork_fence;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lineage_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lineage_w29_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod membership;
mod stored;
pub mod unconfirmed_holds;
pub mod lost_mark;
pub mod split_history;
pub mod owed_erase;
pub mod settled_children;
pub mod unread;

use birth_edge::{Above, Below};
use chain::Loss;
use child_edit_run::Finished;
use lineage_step::{
    ClosedForksGate, EndedParentOutcome, ExpiredEdgeStep, FamilyEdgesNext, FamilyEdgesPrecheck,
    FinishEditStep, LiveBirthLinkCheck, LostRecordProbe, PinEdgeGate, birth_is_unrecorded,
    closed_fork_edge_blocks, closed_forks_gate, ended_parent_outcome, expired_edge_step,
    family_edges_next, family_edges_precheck, family_page_valid, family_page_visits,
    finish_edit_step, incoming_reference_lost, live_birth_has_signal, live_birth_link_check,
    live_child_matches, lost_record_confirmed, lost_record_probe, pin_edge_gate,
    recorded_fork_underway_visible, recorded_forks_incomplete, register_loss_detected,
};
use lineage_w29_step::ChangeEnd;
use super::lineage_secrets::Origin;
use membership::{Bearing, Beginning, Ending, Fate, Founding, Membership, Spending};

/// Each declared loss as `(lost, successor)`. A database may have several: a declaration Logkeeper refused leaves a
/// successor that never wakes beside the one a later declaration made.
pub type LossLinks = BTreeSet<(Uuid, Uuid)>;

const FORMAT: u8 = 10;
const CHILDREN: &str = "children";
const DISPOSING_CHILDREN: &str = "disposing-children";
const LOSSES: &str = "losses";
/// Default keeper-time bound when a standalone fork root pin opens an edge without an explicit birth lease.
const DEFAULT_BIRTH_EDGE_MICROS: i64 = 300_000_000;

/// Durable ownership of an open fork edge on `parent`'s lineage manifest.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EdgeOwner {
    /// A birth preparation attempt: owned until explicit settlement or keeper-witnessed lapse of `expires_at` (micros).
    BirthAttempt { attempt: Uuid, expires_at: i64 },
}

/// One fork edge: when the fork opened it, the parent's newest root then, the roots the fork has read since, each
/// as its position and top-page digest, and its durable owner. No root read yet is a pending edge.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ForkEdge {
    pub opened: i64,
    pub newest: Option<(u64, [u8; 32])>,
    pub roots: Vec<(u64, [u8; 32])>,
    pub owner: EdgeOwner,
    /// The child succeeds the parent after a declared loss. The operator's retry bears the same id however late it comes, so
    /// no deadline refuses this birth: it ends when the child is borne or its id is spent.
    pub loss: bool,
}

impl ForkEdge {
    /// Every root the edge pins.
    pub fn pinned(&self) -> impl Iterator<Item = &(u64, [u8; 32])> {
        self.newest.iter().chain(self.roots.iter())
    }

    fn is_of(&self, attempt: Uuid) -> bool {
        matches!(self.owner, EdgeOwner::BirthAttempt { attempt: current, .. } if current == attempt)
    }

    /// Whether this edge belongs to a birth attempt whose keeper-witnessed deadline has lapsed.
    pub fn is_expired_birth(&self, witnessed_lower: WitnessedLower) -> bool {
        matches!(
            self.owner,
            EdgeOwner::BirthAttempt { expires_at, .. }
                if rtdb_value::lapse::lapsed(Timestamp(expires_at), Some(witnessed_lower))
        )
    }
}

/// The edges of one parent, by child name.
pub type ForkEdges = BTreeMap<String, ForkEdge>;

/// How a database was born of its parent.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Birth {
    /// A fork of the parent's publication at position `at`, read as of `as_of` when its cut was a time.
    Fork { at: u64, as_of: Option<i64> },
    /// A bitemporal fork of the parent's publication at position `at`, capped at `(valid_time, as_of)`.
    BitemporalFork { at: u64, as_of: Option<i64>, valid_time: i64 },
    /// The parent's declared-loss successor.
    DeclaredLoss,
}

impl Birth {
    pub const fn fork(at: u64, as_of: Option<i64>, valid_time: Option<i64>) -> Self {
        match valid_time {
            Some(valid_time) => Self::BitemporalFork { at, as_of, valid_time },
            None => Self::Fork { at, as_of },
        }
    }

    pub const fn fork_at(self) -> Option<u64> {
        match self {
            Self::Fork { at, .. } | Self::BitemporalFork { at, .. } => Some(at),
            Self::DeclaredLoss => None,
        }
    }

    pub const fn as_of(self) -> Option<i64> {
        match self {
            Self::Fork { as_of, .. } | Self::BitemporalFork { as_of, .. } => as_of,
            Self::DeclaredLoss => None,
        }
    }

    pub const fn valid_time(self) -> Option<i64> {
        match self {
            Self::BitemporalFork { valid_time, .. } => Some(valid_time),
            Self::Fork { .. } | Self::DeclaredLoss => None,
        }
    }
}

/// A published root: the owner of its catalog, its log position and the digest of its top page.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NamedRoot {
    pub owner: Uuid,
    pub at: u64,
    pub digest: [u8; 32],
}

/// Which rows a database had when it was born. An erase of its family judges it by this.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum Inherits {
    /// The recorded birth does not say, so nothing proves the database.
    #[default]
    Unstated,
    /// None: the successor of a lost database that never published a root.
    Nothing,
    /// Those of a published root: the one it reads, or the one that its own catalog was projected from.
    Root(NamedRoot),
}

/// The roots that a database was born on, kept with its birth after its birth object and its parent are gone.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BornOn {
    pub source: Inherits,
    /// The catalog of another database that the child reads until it publishes a root of its own.
    pub borrowed: Option<NamedRoot>,
}

/// The database one was born of, and how.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Parent {
    pub database: Uuid,
    pub birth: Birth,
    /// The last version inherited from this parent, kept with the birth after either root retires.
    pub source_through: u64,
    /// The keeper-witnessed upper bound at birth, where one was recorded.
    pub t_birth_hi: Option<Timestamp>,
    pub born_on: BornOn,
}

impl Parent {
    /// Whether `other` is the same birth. A retry may witness another time, and it changes nothing else.
    fn is_birth(self, other: Self) -> bool { Self { t_birth_hi: other.t_birth_hi, ..self } == other }
}

/// One database's manifest. [`body`] writes it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Lineage {
    /// The database this one was forked from, and how.
    pub born_of: Option<Parent>,
    pub edges: ForkEdges,
    live_children: u64,
    child_edit: Option<ChildEdit>,
    unlinked: bool,
    /// The last unlink of this database that found something linked to it ([`spend_unheld`]).
    unlink_refused: Option<Uuid>,
    /// No edge opens, and only a child whose edge is open still joins ([`close_to_readers`]). It never opens again.
    closed: bool,
    /// What became of this database's own birth ([`settle_birth`], [`confirm_birth`]).
    birth: Fate,
}

fn is_open(birth: &Fate) -> bool { *birth == Fate::Open }

impl Default for Fate {
    fn default() -> Self { Self::Open }
}

impl Lineage {
    /// The database this one was forked from.
    pub fn parent(&self) -> Option<Uuid> { self.born_of.map(|parent| parent.database) }

    pub fn has_live_children(&self) -> bool { self.live_children != 0 }

    pub fn has_pending_child_edit(&self) -> bool { self.child_edit.is_some() }

    /// Whether the id has ended or is about to: nothing is linked to it and nothing will be.
    pub fn is_spent(&self) -> bool { self.unlinked }

    /// Whether no fork edge opens on the database any more, which lasts: its id is spent or [`close_to_readers`] closed it.
    pub fn opens_no_edge(&self) -> bool { !self.membership().opens() }

    /// Whether the database is closed to readers and none is linked to it, which lasts ([`close_to_children`]).
    pub fn is_closed_and_free(&self) -> bool {
        let found = self.membership();
        found.closes() && !found.opens()
    }

    /// The catalog of `owner` that the admitted birth reads.
    fn borrows_from(&self, owner: Uuid) -> Option<(u64, [u8; 32])> {
        let root = self.born_of?.born_on.borrowed.filter(|root| root.owner == owner)?;
        Some((root.at, root.digest))
    }

    /// The root of `parent` on which a birth of this database was admitted that an attempt may still finish. The register takes
    /// no other root for it, so every retry has to take this one.
    pub fn unfinished_birth_on(&self, parent: Uuid) -> Option<NamedRoot> {
        let born = self.born_of.filter(|born| born.database == parent && is_open(&self.birth) && !self.unlinked)?;
        match born.born_on.source {
            Inherits::Root(root) if root.owner == parent => Some(root),
            _ => None,
        }
    }

    fn membership(&self) -> Membership<Parent, ChildEdit> {
        Membership {
            born: self.born_of, spent: self.unlinked, children: self.live_children,
            edit: self.child_edit, edges: !self.edges.is_empty(), refused: self.unlink_refused.map(|unlink| unlink.as_u128()),
            closed: self.closed, birth: self.birth,
        }
    }

    /// Takes what a decision over [`Lineage::membership`] stores. Only [`open_birth_edge`] and its siblings change edges.
    fn decide(&mut self, next: Membership<Parent, ChildEdit>) {
        self.born_of = next.born;
        self.unlinked = next.spent;
        self.live_children = next.children;
        self.child_edit = next.edit;
        self.unlink_refused = next.refused.map(Uuid::from_u128);
        self.closed = next.closed;
        self.birth = next.birth;
    }

    /// Whether a child born this way may still be linked to its parent.
    fn joins(&self, born: Parent) -> bool { self.membership().bears() && self.born_of == Some(born) }

    /// No attempt can bear this database any more: its birth was refused, before any parent was recorded ([`refuse_birth`])
    /// or when its fork edge ended ([`settle_birth`]), its certified disposal unlinked it from its parent, or its disposal
    /// finished ([`remove`]). Nothing reads through its birth reference in any of these states.
    pub fn birth_refused(&self) -> bool { self.membership().refused_for_good() }

    /// What this register says of the birth to a walk over the family.
    fn birth_told(&self) -> birth_edge::Recorded<NamedRoot> {
        birth_edge::Recorded {
            over: self.birth_refused(), born: self.born_of.is_some(), borrowed: self.born_of.and_then(|born| born.born_on.borrowed),
        }
    }

    /// Some attempt may have borne this database or may still bear it, so its birth reference must stay.
    pub fn birth_admitted(&self) -> bool { self.membership().bears() && !self.birth_refused() }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ChildEdit {
    id: Uuid,
    child: Uuid,
    change: ChildChange,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ChildChange { Link(Parent), Unlink }

fn manifest(database: Uuid) -> Manifest {
    Manifest { database }
}

/// `database`'s lineage manifest: one tag-CAS register at `lineage/<database>/manifest`, with no revision chain
/// (Pass L §3.2, `unit-store/versioned.rs` deleted).
struct Manifest {
    database: Uuid,
}

/// One read of a manifest; only it can be replaced.
struct Observed {
    tag: Option<Tag>,
    bytes: Option<Bytes>,
}

impl Manifest {
    fn key(&self) -> Result<ObjectKey> {
        Ok(Passthrough::register_entry(Register::Lineage, &format!("{}/manifest", self.database.simple()))?.key().clone())
    }

    async fn read(&self, store: &UnitStore) -> Result<Observed> {
        Ok(match store.get_tagged(&self.key()?).await? {
            None => Observed { tag: None, bytes: None },
            Some((bytes, tag)) => Observed { tag: Some(tag), bytes: Some(bytes) },
        })
    }

    /// Replaces `observed` with `bytes`, creating the manifest when `observed` found none; false if another writer
    /// changed it first.
    async fn swap(&self, store: &UnitStore, observed: &Observed, bytes: Bytes) -> Result<bool> {
        let key = self.key()?;
        Ok(match &observed.tag {
            None => matches!(store.create(&key, bytes).await?, CreateOutcome::Created(_)),
            Some(tag) => matches!(store.replace(&key, tag, bytes).await?, ReplaceOutcome::Replaced(_)),
        })
    }

    /// Whether the manifest still holds what `observed` read.
    async fn is_current(&self, store: &UnitStore, observed: &Observed) -> Result<bool> {
        Ok(self.read(store).await?.tag == observed.tag)
    }

    /// Leaves only the tombstone, also where no manifest was ever written: a birth decides in this register, so an id
    /// whose register were deleted could be born again by an attempt that outlived its disposal.
    async fn remove(&self, store: &UnitStore) -> Result<()> {
        let mut backoff = store.cas_backoff();
        loop {
            backoff.wait().await;
            let observed = self.read(store).await?;
            let lineage = decode(observed.bytes.as_ref())?;
            let ended = match lineage.membership().end() {
                Ending::Ended => return Ok(()),
                Ending::Held => return Err(still_linked()),
                Ending::End(ended) => ended,
            };
            let mut tombstone = Lineage::default();
            tombstone.decide(ended);
            if self.swap(store, &observed, encode(store.keys().entropy().as_ref(), &tombstone)?).await? { return Ok(()); }
        }
    }
}

fn malformed() -> Anomaly { Anomaly::from_code(crate::errors::LINEAGE_MANIFEST, "A lineage manifest is malformed") }

fn decode(bytes: Option<&bytes::Bytes>) -> Result<Lineage> {
    let Some(bytes) = bytes else { return Ok(Lineage::default()) };
    let stored = unframed(bytes, FORMAT, crate::errors::LINEAGE_MANIFEST_FORMAT, "A lineage manifest")?;
    body::read(stored).ok_or_else(malformed)
}

fn fresh_uuid(entropy: &dyn bijection_effects::Entropy) -> Result<Uuid> {
    rtdb_effects::entropy::uuid_from(entropy).map(Uuid::from_bytes).map_err(rtdb_effects::entropy_failed)
}

fn encode(entropy: &dyn bijection_effects::Entropy, lineage: &Lineage) -> Result<bytes::Bytes> {
    let written = body::written(fresh_uuid(entropy)?, lineage).ok_or_else(malformed)?;
    Ok(framed(FORMAT, &written))
}

/// The key `parent`'s manifest names its fork edge to `child` by, the one form every edge is opened, rooted and closed
/// under.
pub fn edge_key(child: Uuid) -> String { child.simple().to_string() }

/// Opens (or transfers to a newer retry attempt) a birth-attempt edge from `parent` to `child` owned by `attempt`
/// until keeper-witnessed lower bound passes `expires_at` (microseconds).
pub async fn open_birth_edge(
    store: &UnitStore, parent: Uuid, child: Uuid, now: i64, attempt: Uuid, expires_at: i64,
    newest: Option<(u64, [u8; 32])>,
) -> Result<()> {
    open_edge(store, parent, child, now, EdgeOwner::BirthAttempt { attempt, expires_at }, newest, false).await
}

/// [`open_birth_edge`] for the birth of `successor`, which succeeds `lost` after a declared loss ([`ForkEdge::loss`]).
pub async fn open_loss_edge(
    store: &UnitStore, lost: Uuid, successor: Uuid, now: i64, attempt: Uuid, expires_at: i64,
) -> Result<()> {
    open_edge(store, lost, successor, now, EdgeOwner::BirthAttempt { attempt, expires_at }, None, true).await
}

async fn open_edge(
    store: &UnitStore, parent: Uuid, child: Uuid, now: i64, owner: EdgeOwner, newest: Option<(u64, [u8; 32])>, loss: bool,
) -> Result<()> {
    let child = edge_key(child);
    let EdgeOwner::BirthAttempt { attempt, .. } = owner;
    edit(store, parent, |lineage| {
        if lineage.unlinked { return Err(unlinked()); }
        let opens = lineage.membership().opens();
        if let Some(existing) = lineage.edges.get_mut(&child) {
            let EdgeOwner::BirthAttempt { attempt: current, .. } = existing.owner;
            if current == attempt { return Ok(false); }
            if !opens { return Err(unlinked()); }
            existing.opened = now;
            existing.owner = owner;
            existing.loss = loss;
            if newest.is_some() { existing.newest = newest; }
            return Ok(true);
        }
        if !opens { return Err(unlinked()); }
        lineage.edges.insert(child.clone(), ForkEdge { opened: now, newest, roots: Vec::new(), owner, loss });
        Ok(true)
    }).await
}

/// The birth of `child` under a fork edge of `parent` is settled for good. Either a root object of `child` keeps what it
/// reads, or no attempt ever bears it of `parent`: its register refuses it, or names another parent. Only [`settle_birth`]
/// makes this value, from that register, and only this value takes an edge away ([`drop_edge`]).
struct SettledBirth { parent: Uuid, child: Uuid }

/// Settles the birth of `child` under `parent`'s fork edge, or answers `None` while an attempt may still bear it.
///
/// An attempt that failed may have a request under way whose outcome nobody knows, so its account settles nothing and
/// neither does a missing root object. With `over` the register of `child` refuses every attempt from here on, before
/// anything the edge holds can go. A root object that lands later then makes nothing: its attempt cannot confirm the birth
/// ([`confirm_birth`]) and no retry reports it.
async fn settle_birth(store: &UnitStore, parent: Uuid, child: Uuid, over: bool) -> Result<Option<SettledBirth>> {
    let recorded = lineage(store, child).await?;
    let settled = |found: &Lineage| found.membership().settles_edge(found.parent() == Some(parent));
    if settled(&recorded) { return Ok(Some(SettledBirth { parent, child })); }
    let rooted = has_root(store, child).await?;
    if !rooted && !over { return Ok(None); }
    // A founder's birth record refuses every attempt of another family, and its register may not even exist.
    if founds_family(store, child, rooted, &recorded).await? {
        return Ok(Some(SettledBirth { parent, child }));
    }
    let mut decided = false;
    edit(store, child, |lineage| {
        decided = settled(lineage);
        if decided { return Ok(false); }
        let Some(next) = lineage.membership().settle_birth(rooted, over) else { return Ok(false) };
        lineage.decide(next);
        decided = true;
        Ok(true)
    }).await?;
    Ok(decided.then_some(SettledBirth { parent, child }))
}

/// Whether `child`, whose register is `recorded`, begins a family of its own.
async fn founds_family(store: &UnitStore, child: Uuid, rooted: bool, recorded: &Lineage) -> Result<bool> {
    Ok(lineage_w29_step::asks_founder(rooted, recorded.born_of.is_some()) && is_founder(store, child).await?)
}

/// Records that `child` is born, once its root object is stored. While its fate was open its fork edge stood, and the object
/// keeps the same files from here on. Refused when the birth was settled against it first: that object makes nothing. A
/// database that records no parent has no edge to hand over from, so nothing is recorded for it.
pub async fn confirm_birth(store: &UnitStore, child: Uuid) -> Result<()> {
    edit(store, child, |lineage| {
        if lineage.birth_refused() { return Err(unlinked()); }
        if lineage.born_of.is_none() { return Ok(false); }
        let Some(next) = lineage.membership().settle_birth(true, false) else { return Ok(false) };
        lineage.decide(next);
        Ok(true)
    }).await
}

/// Takes the edge of a settled birth away: that of `attempt`, or whichever attempt owns it. Answers whether one went.
async fn drop_edge(store: &UnitStore, birth: SettledBirth, attempt: Option<Uuid>) -> Result<bool> {
    let child = edge_key(birth.child);
    let mut removed = false;
    edit(store, birth.parent, |lineage| {
        removed = lineage.edges.get(&child).is_some_and(|edge| attempt.is_none_or(|attempt| edge.is_of(attempt)));
        if removed { lineage.edges.remove(&child); }
        Ok(removed)
    }).await?;
    Ok(removed)
}

/// What a try to close the edge of one birth attempt found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AttemptEdge {
    Closed,
    /// The attempt has no edge: it was closed, or a newer attempt took it over.
    Absent,
    /// The birth is not settled, so the edge stays.
    Unsettled,
}

/// Closes the edge from `parent` to `child` that `attempt` owns, once the birth is settled ([`settle_birth`]). An attempt
/// that gave up passes no time, and its edge stays while the birth is open. When `witnessed_lower` has passed the deadline
/// of the edge, the birth is refused for good first, except that of a declared loss ([`ForkEdge::loss`]).
pub async fn close_birth_edge(
    store: &UnitStore, parent: Uuid, child: Uuid, attempt: Uuid, witnessed_lower: Option<WitnessedLower>,
) -> Result<AttemptEdge> {
    let held = lineage(store, parent).await?;
    let Some(edge) = held.edges.get(&edge_key(child)).filter(|edge| edge.is_of(attempt)) else { return Ok(AttemptEdge::Absent) };
    let over = !edge.loss && witnessed_lower.is_some_and(|lower| edge.is_expired_birth(lower));
    let Some(birth) = settle_birth(store, parent, child, over).await? else { return Ok(AttemptEdge::Unsettled) };
    Ok(if drop_edge(store, birth, Some(attempt)).await? { AttemptEdge::Closed } else { AttemptEdge::Absent })
}

/// The expired edges of one parent after [`settle_expired_edges`].
#[derive(Debug, Default)]
pub struct ExpiredEdges {
    pub closed: usize,
    /// Each edge whose birth could not be settled, by child name, and why. It stays open.
    pub unsettled: Vec<(String, Anomaly)>,
}

fn record_expired_edge_outcome(name: String, outcome: Result<AttemptEdge>, expired: &mut ExpiredEdges) {
    let (is_ok, closed, absent) = match &outcome {
        Ok(AttemptEdge::Closed) => (true, true, false),
        Ok(AttemptEdge::Absent) => (true, false, true),
        Ok(AttemptEdge::Unsettled) => (true, false, false),
        Err(_err) => (false, false, false),
    };
    match (expired_edge_step(true, is_ok, closed, absent), outcome) {
        (ExpiredEdgeStep::CountClosed, _) => expired.closed += 1,
        (ExpiredEdgeStep::RecordUnsettled, _) => expired.unsettled.push((name, birth_undecided())),
        (ExpiredEdgeStep::RecordError, Err(error)) => expired.unsettled.push((name, error)),
        _ => {}
    }
}

async fn settle_one_expired_edge(
    store: &UnitStore, parent: Uuid, name: String, edge: ForkEdge, witnessed_lower: WitnessedLower, expired: &mut ExpiredEdges,
) {
    let is_expired = edge.is_expired_birth(witnessed_lower);
    if matches!(expired_edge_step(is_expired, true, false, false), ExpiredEdgeStep::SkipUnexpired) { return; }
    let EdgeOwner::BirthAttempt { attempt, .. } = edge.owner;
    let outcome = match Uuid::parse_str(&name) {
        Ok(child) => close_birth_edge(store, parent, child, attempt, Some(witnessed_lower)).await,
        Err(_) => Err(malformed()),
    };
    record_expired_edge_outcome(name, outcome, expired);
}

/// Settles the birth behind every edge of `parent` whose keeper-witnessed deadline has lapsed under `witnessed_lower`, and
/// closes those edges ([`close_birth_edge`]). An edge that cannot be settled hinders no other one. An unexpired attempt is
/// never touched.
pub async fn settle_expired_edges(store: &UnitStore, parent: Uuid, witnessed_lower: WitnessedLower) -> Result<ExpiredEdges> {
    let mut expired = ExpiredEdges::default();
    for (name, edge) in lineage(store, parent).await?.edges {
        settle_one_expired_edge(store, parent, name, edge, witnessed_lower, &mut expired).await;
    }
    Ok(expired)
}

/// Why the edge of a declared loss outlives its deadline.
pub fn birth_undecided() -> Anomaly {
    Anomaly::from_code(Kind::Busy(BusyKind::Busy).code(),
        "The successor of a declared loss is neither born nor refused, so its edge stays open")
}

/// Records on the open edge to `child` the root its fork read. A retry that reads a newer root adds it, since an intent
/// may already name the earlier one.
pub async fn root_edge(store: &UnitStore, parent: Uuid, child: Uuid, at: u64, root: [u8; 32]) -> Result<()> {
    let child = edge_key(child);
    edit(store, parent, |lineage| {
        let Some(edge) = lineage.edges.get_mut(&child) else {
            return Err(Anomaly::from_code(crate::errors::FORK_EDGE_MISSING, "A fork's edge closed before it recorded its root"));
        };
        if edge.roots.contains(&(at, root)) { return Ok(false); }
        edge.roots.push((at, root));
        Ok(true)
    }).await
}

/// A candidate pinned against one exact revision of the lineage manifest.
pub struct ForkRootPin {
    manifest: Manifest,
    observed: Observed,
    lineage: Lineage,
    child: String,
    root: (u64, [u8; 32]),
}

impl ForkRootPin {
    /// Admits the validated root only if the pin remained continuously held.
    pub async fn admit(mut self, store: &UnitStore) -> Result<Option<EdgeOwner>> {
        let edge = self.lineage.edges.get_mut(&self.child).ok_or_else(fork_pin_moved)?;
        let owner = edge.owner;
        if edge.roots.contains(&self.root) {
            return Ok(self.manifest.is_current(store, &self.observed).await?.then_some(owner));
        }
        if edge.newest != Some(self.root) {
            return Err(fork_pin_moved());
        }
        edge.roots.push(self.root);
        edge.newest = edge.roots.first().copied();
        Ok(self.manifest.swap(store, &self.observed, encode(store.keys().entropy().as_ref(), &self.lineage)?).await?.then_some(owner))
    }

    /// Releases the failed candidate if the same revision still holds it.
    pub async fn cancel(mut self, store: &UnitStore) -> Result<()> {
        let Some(edge) = self.lineage.edges.get_mut(&self.child) else { return Ok(()); };
        if edge.newest != Some(self.root) || edge.roots.contains(&self.root) { return Ok(()); }
        edge.newest = edge.roots.first().copied();
        if edge.newest.is_none() {
            self.lineage.edges.remove(&self.child);
        }
        self.manifest.swap(store, &self.observed, encode(store.keys().entropy().as_ref(), &self.lineage)?).await?;
        Ok(())
    }
}

fn fork_pin_moved() -> Anomaly {
    Anomaly::from_code(crate::errors::FORK_EDGE_MISSING, "The fork's candidate pin moved before it was admitted")
}

fn apply_fork_root_pin(
    lineage: &mut Lineage, child: &str, now: i64, fallback_attempt: Uuid, fallback_expires: i64, root: (u64, [u8; 32]),
) -> Result<bool> {
    let existing = lineage.edges.get(child);
    let already_pinned = existing.is_some_and(|edge| edge.pinned().any(|held| *held == root));
    let has_pending = existing.is_some_and(|edge| edge.newest.is_some_and(|pending| !edge.roots.contains(&pending)));
    match pin_edge_gate(lineage.unlinked, existing.is_some(), lineage.membership().opens(), already_pinned, has_pending) {
        PinEdgeGate::RejectUnlinked => Err(unlinked()),
        PinEdgeGate::AlreadyPinned => Ok(false),
        PinEdgeGate::RejectConflict => Err(fork_pin_moved()),
        PinEdgeGate::PinNewest => {
            let edge = lineage.edges.entry(child.to_owned()).or_insert_with(|| ForkEdge {
                opened: now,
                newest: None,
                roots: Vec::new(),
                owner: EdgeOwner::BirthAttempt { attempt: fallback_attempt, expires_at: fallback_expires },
                loss: false,
            });
            edge.newest = Some(root);
            Ok(true)
        }
    }
}

/// Pins a candidate for validation without publishing it as an admitted source.
/// Preserves any existing [`EdgeOwner`] (such as an armed [`EdgeOwner::BirthAttempt`]); if no edge was opened first,
/// creates a bounded [`EdgeOwner::BirthAttempt`] so no unexpirable edge can leak on crash.
pub async fn begin_fork_root_pin(
    store: &UnitStore, parent: Uuid, child: Uuid, now: i64, root: (u64, [u8; 32]),
) -> Result<ForkRootPin> {
    let child = edge_key(child);
    let fallback_attempt = fresh_uuid(store.keys().entropy().as_ref())?;
    let fallback_expires = now.saturating_add(DEFAULT_BIRTH_EDGE_MICROS);
    edit(store, parent, |lineage| {
        if !lineage.edges.contains_key(&child) && !lineage.membership().opens() { return Err(unlinked()); }
        apply_fork_root_pin(lineage, &child, now, fallback_attempt, fallback_expires, root)
    }).await?;
    let manifest = manifest(parent);
    let observed = manifest.read(store).await?;
    let lineage = decode(observed.bytes.as_ref())?;
    if !lineage.edges.get(&child).is_some_and(|edge| edge.pinned().any(|held| *held == root)) {
        return Err(fork_pin_moved());
    }
    Ok(ForkRootPin { manifest, observed, lineage, child, root })
}

/// Closes the edge from `parent` to `child`, whichever attempt owns it, once the birth is settled ([`settle_birth`]). Answers
/// whether no edge to `child` is left. While an attempt may still bear the child it changes nothing, and only the deadline
/// of the edge ends that ([`close_birth_edge`], [`settle_expired_edges`]). A child that was born stays one of `parent`'s
/// children.
pub async fn close_edge(store: &UnitStore, parent: Uuid, child: Uuid) -> Result<bool> {
    let Some(birth) = settle_birth(store, parent, child, false).await? else {
        return Ok(!lineage(store, parent).await?.edges.contains_key(&edge_key(child)));
    };
    drop_edge(store, birth, None).await?;
    Ok(true)
}

/// Takes the edge to `child` away whatever stands, as a test's stand-in for losing it. Production has no such call.
#[cfg(any(test, feature = "test-support"))]
pub async fn withdraw_edge(store: &UnitStore, parent: Uuid, child: Uuid) -> Result<()> {
    let child = edge_key(child);
    edit(store, parent, |lineage| Ok(lineage.edges.remove(&child).is_some())).await
}

fn child_entry(parent: Uuid, index: &str, child: Uuid) -> Result<Passthrough> {
    Ok(Passthrough::register_entry(Register::Lineage, &format!("{}/{index}/{}", parent.simple(), child.simple()))?)
}

async fn contains(store: &UnitStore, entry: &Passthrough) -> Result<bool> {
    match store.read_object(entry.key(), ObjectRead::Fresh).await {
        Ok(bytes) => {
            if !unframed(&bytes, FORMAT, crate::errors::LINEAGE_MANIFEST_FORMAT, "A lineage index entry")?.is_empty() {
                return Err(malformed());
            }
            Ok(true)
        }
        Err(StorageError::MissingObject(_)) => Ok(false),
        Err(error) => Err(error.into()),
    }
}

pub async fn has_child(store: &UnitStore, parent: Uuid, child: Uuid) -> Result<bool> {
    if !contains(store, &child_entry(parent, CHILDREN, child)?).await? { return Ok(false); }
    let child = lineage(store, child).await?;
    Ok(child.parent() == Some(parent) && !child.unlinked)
}

const CHILD_PAGE_SIZE: usize = 128;

/// Bound on the evidence retained in-memory by the fast-path reachability pass.
pub const REACH_ENTRIES: usize = 16_384;

/// Member ceiling for collection and ancestry. Historical inventory retains up to twice this many identities.
pub const MAX_CLOSURE_MEMBERS: usize = 262_144;

pub fn reach_limit() -> Anomaly {
    Anomaly::from_code(Kind::Busy(BusyKind::ResourceExhausted).code(), "The collection reachability inventory is full")
}

async fn indexed(store: &UnitStore, parent: Uuid, index: &str) -> Result<BTreeSet<Uuid>> {
    Ok(indexed_with_limit(store, parent, index, usize::MAX).await?.into_value())
}

/// The whole index, or an error. A longer one than `limit` is refused, never cut.
async fn indexed_with_limit(store: &UnitStore, parent: Uuid, index: &str, limit: usize) -> Result<Listing<BTreeSet<Uuid>>> {
    let directory = ObjectKey::new(format!("{}/{}/{index}", Register::Lineage.root(), parent.simple()))?;
    let mut pages = Gathering::begin(BTreeSet::new());
    while let Some(after) = pages.asks() {
        let answer = store.list_page(&directory, after, CHILD_PAGE_SIZE).await;
        let page = pages.take(answer, Some(&directory))?;
        let ids = pages.held();
        for object in &page.entries {
            let name = object.key.as_str().rsplit('/').next().ok_or_else(malformed)?;
            ids.insert(Uuid::try_parse(name).map_err(|_| malformed())?);
            if ids.len() > limit { return Err(reach_limit()); }
        }
    }
    Ok(pages.finish(Some(&directory))?)
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum FamilyEdges {
    #[default]
    Start,
    Live { after: String, matched: u64, pinned: u64 },
    Disposing { after: Option<String> },
}

pub struct FamilyEdgePage {
    pub members: Vec<Uuid>,
    pub visits: u32,
    pub next: Option<FamilyEdges>,
}

fn family_edges_incomplete() -> Anomaly {
    Anomaly::from_code(Kind::Busy(BusyKind::Busy).code(), "Family membership changed while listing a parent's child edges")
}

fn family_edges_cursor(edge: FamilyEdges) -> (&'static str, Option<String>, u64, u64) {
    match edge {
        FamilyEdges::Start => (CHILDREN, None, 0, 0),
        FamilyEdges::Live { after, matched, pinned } => (CHILDREN, Some(after), matched, pinned),
        FamilyEdges::Disposing { after } => (DISPOSING_CHILDREN, after, 0, 0),
    }
}

async fn collect_family_page_members(
    store: &UnitStore, parent: Uuid, current: &Lineage, is_live: bool, entries: &[rtdb_blob::BlobMeta],
    matched: &mut u64, pinned: &mut u64,
) -> Result<Vec<Uuid>> {
    let mut members = Vec::new();
    for object in entries {
        let name = object.key.as_str().rsplit('/').next().ok_or_else(malformed)?;
        let child = Uuid::try_parse(name).map_err(|_| malformed())?;
        if is_live {
            let record = lineage(store, child).await?;
            if !live_child_matches(record.unlinked, record.parent() == Some(parent)) { continue; }
            *matched += 1;
            *pinned += u64::from(current.edges.contains_key(&edge_key(child)));
        }
        members.push(child);
    }
    Ok(members)
}

fn advance_family_edges(
    is_live: bool, after: Option<String>, matched: u64, pinned: u64, current: &Lineage,
) -> Result<Option<FamilyEdges>> {
    match (family_edges_next(is_live, after.is_some(), matched, current.live_children, pinned, current.edges.len() as u64), after) {
        (FamilyEdgesNext::ContinueLive, Some(after)) => Ok(Some(FamilyEdges::Live { after, matched, pinned })),
        (FamilyEdgesNext::StartDisposing, _) => Ok(Some(FamilyEdges::Disposing { after: None })),
        (FamilyEdgesNext::Incomplete, _) => Err(family_edges_incomplete()),
        (FamilyEdgesNext::ContinueDisposing, Some(after)) => Ok(Some(FamilyEdges::Disposing { after: Some(after) })),
        _ => Ok(None),
    }
}

/// One bounded physical listing under the fixed parent. Declared-loss successors
/// are live child links and appear in that index while their link is admitted.
pub async fn family_edges(
    store: &UnitStore, parent: Uuid, edge: FamilyEdges, limit: u32,
) -> Result<FamilyEdgePage> {
    let (index, after, mut matched, mut pinned) = family_edges_cursor(edge);
    let current = lineage(store, parent).await?;
    let limit = match family_edges_precheck(current.has_pending_child_edit(), limit as usize, CHILD_PAGE_SIZE) {
        FamilyEdgesPrecheck::PendingEdit => return Err(family_edges_incomplete()),
        FamilyEdgesPrecheck::ZeroLimit => return Err(reach_limit()),
        FamilyEdgesPrecheck::Proceed { page_limit } => page_limit,
    };
    let directory = ObjectKey::new(format!("{}/{}/{index}", Register::Lineage.root(), parent.simple()))?;
    let after = after.map(rtdb_blob::ListContinuation::new);
    let page = store.list_page(&directory, after.as_ref(), limit).await?;
    if !family_page_valid(page.entries.len(), limit, page.next.is_some(), page.next == after) {
        return Err(family_edges_incomplete());
    }
    let visits = family_page_visits(page.entries.len() as u32);
    let members = collect_family_page_members(store, parent, &current, index == CHILDREN, &page.entries, &mut matched, &mut pinned).await?;
    let next = advance_family_edges(index == CHILDREN, page.next.map(|next| next.as_str().to_owned()), matched, pinned, &current)?;
    Ok(FamilyEdgePage { members, visits, next })
}

/// The next bounded page of live un-unlinked children under `parent`, `None` once `walk` has taken the last one.
pub async fn children_page(store: &UnitStore, parent: Uuid, walk: &mut ListingWalk) -> Result<Option<Vec<Uuid>>> {
    let Some(after) = walk.asks() else { return Ok(None) };
    let directory = ObjectKey::new(format!("{}/{}/{CHILDREN}", Register::Lineage.root(), parent.simple()))?;
    let page = store.list_page(&directory, after, CHILD_PAGE_SIZE).await?;
    walk.advance(page.next, Some(&directory))?;
    let mut children = Vec::new();
    for object in &page.entries {
        let name = object.key.as_str().rsplit('/').next().ok_or_else(malformed)?;
        let child = Uuid::try_parse(name).map_err(|_| malformed())?;
        let recorded = lineage(store, child).await?;
        if !recorded.unlinked && recorded.parent() == Some(parent) {
            children.push(child);
        }
    }
    Ok(Some(children))
}

/// The children whose disposal has yet to unlink them.
pub async fn children(store: &UnitStore, parent: Uuid) -> Result<BTreeSet<Uuid>> {
    let mut children = BTreeSet::new();
    for child in indexed(store, parent, CHILDREN).await? {
        let recorded = lineage(store, child).await?;
        if !recorded.unlinked && recorded.parent() == Some(parent) {
            children.insert(child);
        }
    }
    Ok(children)
}

/// The version that each linked fork child of `parent` was born at. A declared-loss successor has none.
/// A child is left out once its disposal unlinks it.
pub async fn birth_cuts(store: &UnitStore, parent: Uuid) -> Result<Vec<u64>> {
    let mut cuts = Vec::new();
    for child in indexed(store, parent, CHILDREN).await? {
        let recorded = lineage(store, child).await?;
        if recorded.unlinked { continue; }
        cuts.extend(recorded.born_of.filter(|born| born.database == parent).and_then(|born| born.birth.fork_at()));
    }
    Ok(cuts)
}

/// Children still represented in the family's retention floor while disposal unlinks them.
pub async fn disposing_children(store: &UnitStore, parent: Uuid) -> Result<BTreeSet<Uuid>> {
    indexed(store, parent, DISPOSING_CHILDREN).await
}

/// Keeps the child visible to floor readers before its live child edge is unlinked.
pub async fn hold_disposing_child(store: &UnitStore, parent: Uuid, child: Uuid) -> Result<()> {
    fork_retention::register(store, parent, child).await?;
    child_entry(parent, DISPOSING_CHILDREN, child)?.write(store, framed(FORMAT, &[])).await?;
    Ok(())
}

/// Releases the retention membership after the settled disposal receipt is durable. The receipt is a record of the
/// collection, so its one caller in production is `CollectionRecords::release_disposed_child`, which reads it.
pub async fn release_disposing_child(store: &UnitStore, parent: Uuid, child: Uuid) -> Result<()> {
    rtdb_unit_store::passthrough::delete_missing_ok(store, child_entry(parent, DISPOSING_CHILDREN, child)?.key()).await
}

const BIRTH_ROOTS: &str = "birth-roots";
const BIRTH_ROOT_FORMAT: u8 = 2;

/// Says that `child` may be born on this catalog of `parent`, before the birth is admitted. An attempt that comes late writes it
/// again, also with another root, so from the admission on the child's own register says which root it is
/// ([`birth_root_reference`]).
pub async fn reference_birth_root(
    store: &UnitStore, parent: Uuid, child: Uuid, at: u64, root: [u8; 32],
) -> Result<()> {
    let body = rtdb_value::codec::image(&stored::BirthRoot { position: at, root });
    child_entry(parent, BIRTH_ROOTS, child)?.write(store, framed(BIRTH_ROOT_FORMAT, &body)).await?;
    Ok(())
}

/// Releases `child`'s reference to a catalog of `owner`, once `child`'s own register says that nobody reads through it, or
/// that register records no birth and the birth record says that `child` founded its family
/// ([`Membership::settles_reference`]). Answers false, and changes nothing, otherwise: a child born on the catalog reads it
/// through this reference alone. A birth record that cannot be read fails the call, and the reference stays.
/// [`refuse_birth`] settles a child of which nothing is recorded.
pub async fn release_birth_root(store: &UnitStore, owner: Uuid, child: Uuid) -> Result<bool> {
    let recorded = lineage(store, child).await?;
    let owned = !recorded.is_spent() && leads_to(store, owner, child).await?;
    let founded = !recorded.is_spent() && recorded.born_of.is_none() && is_founder(store, child).await?;
    if !recorded.membership().settles_reference(owned, founded) { return Ok(false); }
    delete_birth_root(store, owner, child).await?;
    Ok(true)
}

/// Whether the birth record of `database` says that it founded its family. The successor of an imported database that
/// never flushed has the record of an import and reads that database's catalog, so an import is no such answer.
async fn is_founder(store: &UnitStore, database: Uuid) -> Result<bool> {
    Ok(super::lineage_secrets::origin(store, database).await? == Some(Origin::Founder))
}

async fn delete_birth_root(store: &UnitStore, owner: Uuid, child: Uuid) -> Result<()> {
    rtdb_unit_store::passthrough::delete_missing_ok(store, child_entry(owner, BIRTH_ROOTS, child)?.key()).await
}

/// Takes a reference away whatever stands, as a test's stand-in for losing it. Production has no such call.
#[cfg(any(test, feature = "test-support"))]
pub async fn withdraw_birth_root(store: &UnitStore, owner: Uuid, child: Uuid) -> Result<()> {
    delete_birth_root(store, owner, child).await
}

/// The catalog of `parent` that `child` was or may be born on, while its reference stands. The register of an admitted child
/// decides which root. Where it names no catalog of `parent`, the reference counts as written, which keeps too much for a child
/// that no attempt bore. For a child whose register was lost it can keep the wrong root: the one of a late attempt that was
/// refused but wrote the reference again first. That takes both faults.
pub async fn birth_root_reference(store: &UnitStore, parent: Uuid, child: Uuid) -> Result<Option<(u64, [u8; 32])>> {
    let Some(written) = written_reference(store, parent, child).await? else { return Ok(None) };
    Ok(Some(lineage(store, child).await?.borrows_from(parent).unwrap_or(written)))
}

/// What the last attempt wrote.
async fn written_reference(store: &UnitStore, parent: Uuid, child: Uuid) -> Result<Option<(u64, [u8; 32])>> {
    let entry = child_entry(parent, BIRTH_ROOTS, child)?;
    let bytes = match store.read_object(entry.key(), ObjectRead::Fresh).await {
        Ok(bytes) => bytes,
        Err(StorageError::MissingObject(_)) => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let body = unframed(&bytes, BIRTH_ROOT_FORMAT, crate::errors::FORK_ROOT_REFERENCE_FORMAT, "A fork root reference")?;
    let stored::BirthRoot { position, root } = rtdb_value::codec::read_image(body).map_err(|_| malformed())?;
    Ok(Some((position, root)))
}

pub async fn birth_root_references(store: &UnitStore, parent: Uuid) -> Result<Listing<BTreeMap<Uuid, (u64, [u8; 32])>>> {
    let children = indexed_with_limit(store, parent, BIRTH_ROOTS, usize::MAX).await?;
    let mut roots = BTreeMap::new();
    for &child in children.iter() {
        if let Some(root) = birth_root_reference(store, parent, child).await? {
            roots.insert(child, root);
        }
    }
    Ok(children.with(roots))
}

/// Probes the retired owner-reference directory without opening its entries.
pub async fn has_owner_references(store: &UnitStore, owner: Uuid) -> Result<bool> {
    let directory = ObjectKey::new(format!("{}/{}/references", Register::Lineage.root(), owner.simple()))?;
    let mut walk = ListingWalk::begin();
    while let Some(after) = walk.asks() {
        let page = store.list_page(&directory, after, 1).await?;
        if !page.entries.is_empty() { return Ok(true); }
        walk.advance(page.next, Some(&directory))?;
    }
    Ok(false)
}

/// One birth on the way from a database to its founder.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Inherited {
    /// The database born of `birth.database`.
    pub child: Uuid,
    pub birth: Parent,
    /// The last version of `birth.database`'s line that the database the walk started from shares: the least cut of
    /// every birth crossed, since a nested fork below an earlier cut inherits nothing above it.
    pub through: u64,
}

/// The births of one database's ancestry, nearest first, read from each manifest as the walk reaches it.
pub struct Ancestry<'a> {
    store: &'a UnitStore,
    child: Uuid,
    through: u64,
    seen: BTreeSet<Uuid>,
}

impl<'a> Ancestry<'a> {
    pub fn of(store: &'a UnitStore, database: Uuid) -> Self {
        Self { store, child: database, through: u64::MAX, seen: BTreeSet::from([database]) }
    }

    /// Crosses the next birth, `None` where the walk ends. A register that was lost, or lost and written again by a later child,
    /// records no birth, and that alone makes no founder: the walk ends only where the birth record agrees ([`Descent::require`]),
    /// and is refused otherwise. A parent already crossed is refused as a cycle.
    pub async fn parent(&mut self) -> Result<Option<Inherited>> {
        match self.cross().await? {
            ControlFlow::Continue(birth) => Ok(Some(birth)),
            ControlFlow::Break(top) => {
                // Only the database that the walk started from has nobody below it who leads there.
                let descent = if self.seen.len() > 1 { Descent::above(Vec::new()) } else { Descent::unfolded(Vec::new()) };
                descent.require(self.store, self.child, &top).await?;
                Ok(None)
            }
        }
    }

    /// Crosses the next birth that a register records, or gives the register that records none.
    async fn cross(&mut self) -> Result<ControlFlow<Lineage, Inherited>> {
        let own = lineage(self.store, self.child).await?;
        let Some(birth) = own.born_of else { return Ok(ControlFlow::Break(own)) };
        if self.seen.len() == MAX_CLOSURE_MEMBERS { return Err(reach_limit()); }
        if !self.seen.insert(birth.database) {
            return Err(Anomaly::from_code(crate::errors::LINEAGE_CYCLE, "A database's lineage contains a parent cycle"));
        }
        self.through = self.through.min(birth.source_through);
        let child = std::mem::replace(&mut self.child, birth.database);
        Ok(ControlFlow::Continue(Inherited { child, birth, through: self.through }))
    }
}

/// `database` and its ancestors, nearest first. An ancestor's register stays while a child is linked to it.
async fn with_ancestors(store: &UnitStore, database: Uuid) -> Result<Vec<Uuid>> {
    let mut line = vec![database];
    let mut ancestry = Ancestry::of(store, database);
    while let Some(inherited) = ancestry.parent().await? { line.push(inherited.birth.database); }
    Ok(line)
}

/// The database that `database`'s line was forked from: its own parent, or for the successor of a declared loss the parent of
/// the first database of the line. `None` for a line that no fork began. The register of a lost database stays while its
/// successor is linked to it.
pub async fn forked_from(store: &UnitStore, database: Uuid) -> Result<Option<Uuid>> {
    let mut ancestry = Ancestry::of(store, database);
    while let Some(Inherited { birth, .. }) = ancestry.parent().await? {
        if birth.birth != Birth::DeclaredLoss { return Ok(Some(birth.database)); }
    }
    Ok(None)
}

/// Whether `database` is `listed`, or continues it after declared losses. The end of the line without `listed` is a "no".
pub async fn continues(store: &UnitStore, database: Uuid, listed: Uuid) -> Result<bool> {
    if database == listed { return Ok(true); }
    let mut ancestry = Ancestry::of(store, database);
    while let Some(Inherited { birth, .. }) = ancestry.parent().await? {
        if birth.birth != Birth::DeclaredLoss { return Ok(false); }
        if birth.database == listed { return Ok(true); }
    }
    Ok(false)
}

/// The catalog that a sharing child was born on, as its own side tells it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IncomingBirth {
    pub catalog: NamedRoot,
    /// The register names the catalog, and the reference under its owner is gone.
    pub lost: bool,
}

async fn incoming_birth_unrecorded_flags(store: &UnitStore, child: Uuid, told: birth_edge::Recorded<NamedRoot>) -> Result<(bool, bool)> {
    // The first root object follows the register, so a register that is read after the object and names no birth was lost.
    if !birth_is_unrecorded(told.over, told.born) { return Ok((false, false)); }
    let member = super::lineage_secrets::origin(store, child).await? == Some(Origin::Member);
    let rooted = member && has_root(store, child).await? && stands_without_a_birth(store, child).await?;
    Ok((member, rooted))
}

/// Finds the catalog a sharing child was born on. The register of the child is asked first. An unflushed loss may inherit the same
/// catalog as its predecessor. A child whose register was lost is refused ([`crate::errors::LINEAGE_REGISTER_LOST`]), because
/// nobody can tell whose files it shares.
pub async fn incoming_birth(store: &UnitStore, child: Uuid) -> Result<Option<IncomingBirth>> {
    let told = lineage(store, child).await?.birth_told();
    let (member, rooted) = incoming_birth_unrecorded_flags(store, child, told).await?;
    match birth_edge::above(told, member, rooted) {
        Above::Nobody => Ok(None),
        Above::Lost => Err(Anomaly::from_code(crate::errors::LINEAGE_REGISTER_LOST, format!(
            "{child} was born of another database and has a root, but its lineage register is gone, so nobody can tell whose files it shares"))),
        Above::On(catalog) => {
            let lost = incoming_reference_lost(written_reference(store, catalog.owner, child).await?.is_none(), lineage(store, child).await?.birth_refused());
            Ok(Some(IncomingBirth { catalog, lost }))
        }
        Above::AskReferences => {
            let mut ancestry = Ancestry::of(store, child);
            while let Some(Inherited { birth, .. }) = ancestry.parent().await? {
                if let Some((at, digest)) = birth_root_reference(store, birth.database, child).await? {
                    return Ok(Some(IncomingBirth { catalog: NamedRoot { owner: birth.database, at, digest }, lost: false }));
                }
                if birth.birth != Birth::DeclaredLoss { break; }
            }
            Ok(None)
        }
    }
}

/// The catalog of [`incoming_birth`] by its owner.
pub async fn incoming_birth_catalog(store: &UnitStore, child: Uuid) -> Result<Option<(Uuid, (u64, [u8; 32]))>> {
    Ok(incoming_birth(store, child).await?.map(|birth| (birth.catalog.owner, (birth.catalog.at, birth.catalog.digest))))
}

/// Whether the register of `child`, read now, names no birth and no end.
async fn stands_without_a_birth(store: &UnitStore, child: Uuid) -> Result<bool> {
    let told = lineage(store, child).await?.birth_told();
    Ok(!told.over && !told.born)
}

/// Whether `owner` is `child`'s direct parent or is reached from `child` through a chain of [`Birth::DeclaredLoss`] hops
/// (matching [`incoming_birth_catalog`]). A register on that chain without a birth ends it only for a founder. Another
/// database lost its register and a later fork wrote it again, so `owner` may lie beyond it and the answer is `true`.
async fn leads_to(store: &UnitStore, owner: Uuid, child: Uuid) -> Result<bool> {
    let mut ancestry = Ancestry::of(store, child);
    let mut last = child;
    while let ControlFlow::Continue(Inherited { birth, .. }) = ancestry.cross().await? {
        if birth.database == owner { return Ok(true); }
        if birth.birth != Birth::DeclaredLoss { return Ok(false); }
        last = birth.database;
    }
    Ok(!is_founder(store, last).await?)
}

/// A record of a birth that was not found although the others say that it has to stand.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum LostRecord {
    /// The lineage register of the child.
    Register,
    /// The reference under the owner of the catalog.
    Reference,
    /// The entry in the parent's list of children.
    ListEntry,
    BirthRecord,
}

/// What the records of `member`, which the permanent register of an imported family lists, say of it. An import writes its birth
/// record before its root, and the end of a member spends the register before it takes the others. So the register is read last, and a
/// record that is missing beside a root is read again.
pub async fn member_seen(store: &UnitStore, member: Uuid) -> Result<rtdb_reclaim::MemberSeen> {
    let mut recorded = super::lineage_secrets::has_birth(store, member).await?;
    let rooted = has_root(store, member).await?;
    if !recorded && rooted { recorded = super::lineage_secrets::has_birth(store, member).await?; }
    let register = lineage(store, member).await?;
    Ok(rtdb_reclaim::MemberSeen { spent: register.is_spent(), recorded, rooted, begun: register != Lineage::default() })
}

/// One child that may read the files of a database, as the database's side tells it ([`birth_edge::below`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LiveBirth {
    pub child: Uuid,
    /// The catalog that the child was born on. `None` if no record says which: the child is then asked whatever the file.
    pub catalog: Option<NamedRoot>,
    /// It never decides anything here. An operator has to restore the record before another one goes.
    pub lost: Option<LostRecord>,
}

async fn is_live_birth_linked(store: &UnitStore, parent: Uuid, child: Uuid, recorded: &Lineage, told: birth_edge::Recorded<NamedRoot>) -> Result<bool> {
    match live_birth_link_check(recorded.parent() == Some(parent), told.borrowed.is_some_and(|root| root.owner == parent), told.born, told.over) {
        LiveBirthLinkCheck::DirectLink => Ok(true),
        LiveBirthLinkCheck::CheckLeadsTo => leads_to(store, parent, child).await,
        LiveBirthLinkCheck::Unlinked => Ok(false),
    }
}

/// Reads what `parent` is told of `child`, `None` if the child reads none of its catalogs. `found` says whether the child stands
/// in the list of children, where the caller can tell.
async fn live_birth(store: &UnitStore, parent: Uuid, child: Uuid, found: Option<bool>) -> Result<Option<LiveBirth>> {
    let written = written_reference(store, parent, child).await?.map(|(at, digest)| NamedRoot { owner: parent, at, digest });
    let listed = found == Some(true);
    if !live_birth_has_signal(written.is_some(), listed) { return Ok(None); }
    let recorded = lineage(store, child).await?;
    let told = recorded.birth_told();
    let linked = is_live_birth_linked(store, parent, child, &recorded, told).await?;
    let catalog = match birth_edge::below(told, linked, written, listed) {
        Below::Nothing => return Ok(None),
        Below::On(root) => Some(root),
        Below::Unknown => None,
    };
    let lost = lost_record(store, parent, child, &recorded, written, found, catalog).await?;
    Ok(Some(LiveBirth { child, catalog, lost }))
}

async fn probe_register_lost(store: &UnitStore, child: Uuid, born_of_none: bool, found_present: bool) -> Result<bool> {
    if !born_of_none { return Ok(false); }
    let has_root_obj = if found_present { false } else { has_root(store, child).await? };
    let unrecorded = if found_present || has_root_obj { stands_without_a_birth(store, child).await? } else { false };
    Ok(register_loss_detected(born_of_none, found_present, has_root_obj, unrecorded))
}

async fn confirm_lost_record(store: &UnitStore, child: Uuid, missing: Option<LostRecord>) -> Result<Option<LostRecord>> {
    let Some(kind) = missing else { return Ok(None) };
    let refused = lineage(store, child).await?.birth_refused();
    Ok(lost_record_confirmed(true, refused).then_some(kind))
}

async fn probe_secondary_lost_record(
    store: &UnitStore, parent: Uuid, child: Uuid, probe: LostRecordProbe,
) -> Result<Option<LostRecord>> {
    let missing = match probe {
        LostRecordProbe::CheckReference => written_reference(store, parent, child).await?.is_none().then_some(LostRecord::Reference),
        LostRecordProbe::CheckListEntry => (!contains(store, &child_entry(parent, CHILDREN, child)?).await?).then_some(LostRecord::ListEntry),
        LostRecordProbe::CheckBirthRecord => (!super::lineage_secrets::has_birth(store, child).await?).then_some(LostRecord::BirthRecord),
        LostRecordProbe::None => None,
    };
    confirm_lost_record(store, child, missing).await
}

/// The first record of a birth that is gone. A birth writes its birth record, its reference, its register, the list entry and its
/// first root object in this order, and the end of the child spends the register before it takes one of the others. So each
/// answer here reads the missing record again and then the register.
async fn lost_record(
    store: &UnitStore, parent: Uuid, child: Uuid, recorded: &Lineage, written: Option<NamedRoot>, found: Option<bool>, catalog: Option<NamedRoot>,
) -> Result<Option<LostRecord>> {
    if probe_register_lost(store, child, recorded.born_of.is_none(), found == Some(true)).await? {
        return Ok(Some(LostRecord::Register));
    }
    let probe = lost_record_probe(
        written.is_some(),
        catalog.is_some_and(|root| root.owner == parent),
        found == Some(false),
        recorded.parent() == Some(parent),
        matches!(recorded.birth, Fate::Borne),
    );
    probe_secondary_lost_record(store, parent, child, probe).await
}

/// A walk over the births of one parent: first the references under it, then its list of children.
pub struct BirthWalk {
    pub references: ListingWalk,
    pub children: ListingWalk,
}

impl BirthWalk {
    pub fn begin() -> Self { Self { references: ListingWalk::begin(), children: ListingWalk::begin() } }
}

/// The next bounded page of the births of `parent` (`CHILD_PAGE_SIZE`), `None` once `walk` has taken the last one. Wide lineages
/// can so probe and prune sharing edges in O(page) memory without hitting [`REACH_ENTRIES`]. A child with a reference and a list
/// entry comes twice.
pub async fn live_birth_catalogs_page(store: &UnitStore, parent: Uuid, walk: &mut BirthWalk) -> Result<Option<Vec<LiveBirth>>> {
    let (index, listed, walk) = if walk.references.asks().is_some() {
        (BIRTH_ROOTS, None, &mut walk.references)
    } else {
        (CHILDREN, Some(true), &mut walk.children)
    };
    let Some(after) = walk.asks() else { return Ok(None) };
    let directory = ObjectKey::new(format!("{}/{}/{index}", Register::Lineage.root(), parent.simple()))?;
    let page = store.list_page(&directory, after, CHILD_PAGE_SIZE).await?;
    walk.advance(page.next, Some(&directory))?;
    let mut births = Vec::new();
    for object in &page.entries {
        let name = object.key.as_str().rsplit('/').next().ok_or_else(malformed)?;
        let child = Uuid::try_parse(name).map_err(|_| malformed())?;
        births.extend(live_birth(store, parent, child, listed).await?);
    }
    Ok(Some(births))
}

/// Every child that may read a catalog of `parent`, or one that it inherited through `parent`. The references are listed before the
/// children, and each child once.
pub async fn live_birth_catalogs(store: &UnitStore, parent: Uuid) -> Result<Listing<Vec<LiveBirth>>> {
    let references = indexed_with_limit(store, parent, BIRTH_ROOTS, REACH_ENTRIES).await?;
    let children = indexed_with_limit(store, parent, CHILDREN, REACH_ENTRIES).await?;
    let mut live = Vec::new();
    for &child in references.union(&children) {
        live.extend(live_birth(store, parent, child, Some(children.contains(&child))).await?);
    }
    Ok(children.with(live).joined(references.since()))
}

/// The births of `parent` that no reference under it tells of. `referenced` names the children that have one.
pub async fn births_without_reference(
    store: &UnitStore, parent: Uuid, referenced: &BTreeSet<Uuid>,
) -> Result<Listing<Vec<LiveBirth>>> {
    let children = indexed_with_limit(store, parent, CHILDREN, usize::MAX).await?;
    let mut live = Vec::new();
    for &child in children.difference(referenced) {
        live.extend(live_birth(store, parent, child, Some(true)).await?);
    }
    Ok(children.with(live))
}

/// Settles a birth of `child` on one of `owner`'s catalogs that nothing else keeps any more. Answers whether the birth
/// is refused.
/// The child's manifest decides, whatever its attempts saw. An attempt writes its birth object only after the manifest
/// records the parent ([`record_child`], [`record_loss`]). When it already does, some attempt may have borne the child
/// or may still bear it: if `owner` is the admitted birth's catalog owner ([`leads_to`]), its reference stays;
/// if `child` was admitted under a disjoint lineage (or is a founder with children), only the losing `owner`'s stale reference
/// is released while leaving `child`'s manifest and birth secret untouched. Otherwise the refusal is written in the same
/// register first, and no attempt can record a parent after it, so the reference and the family record can go.
/// A manifest without a birth beside a stored root was lost: the child was born, so neither its id nor its reference goes
/// ([`has_root`]).
/// A settlement interrupted after the refusal is completed by any later call, which also removes what a stalled attempt
/// wrote again for a refused or disposed child. The refused id is never born.
pub async fn refuse_birth(store: &UnitStore, owner: Uuid, child: Uuid) -> Result<bool> {
    let borne = has_root(store, child).await?;
    let mut admitted = false;
    edit(store, child, |lineage| {
        let decided = lineage.membership().spend_unborn();
        admitted = match &decided {
            Founding::Spend(_) => borne,
            Founding::Born | Founding::Held => true,
            Founding::Spent => false,
        };
        match decided {
            Founding::Spend(next) if !borne => { lineage.decide(next); Ok(true) }
            _ => Ok(false),
        }
    }).await?;
    release_birth_root(store, owner, child).await?;
    if admitted { return Ok(false); }
    super::lineage_secrets::forget_birth(store, child).await?;
    Ok(true)
}

/// Whether a root object of `database` is stored: the one it was born with, or one it cut. The first is written only after
/// the manifest records the birth, and collection takes it only once the database has published another. So where this
/// answers no and the manifest, read later, records no birth, no attempt has borne the database yet. An object whose name is
/// closed does not count: a send that outlived the close may have stored it.
pub async fn has_root(store: &UnitStore, database: Uuid) -> Result<bool> {
    let directory = Passthrough::roots(database)?;
    let mut walk = ListingWalk::begin();
    while let Some(after) = walk.asks() {
        let page = store.list_page(&directory, after, 1).await?;
        for entry in &page.entries {
            if !store.name_is_closed(&entry.key).await? { return Ok(true); }
        }
        walk.advance(page.next, Some(&directory))?;
    }
    Ok(false)
}

/// Refuses an attempt to bear `child` of `parent` before it writes anything, once a birth of `child` was refused, `child` was
/// disposed or another parent bore it. [`record_child`] and [`record_loss`] decide the same again, atomically.
pub async fn require_birth_open(store: &UnitStore, child: Uuid, parent: Option<Uuid>) -> Result<()> {
    let recorded = lineage(store, child).await?;
    if recorded.birth_refused() { return Err(unlinked()); }
    if recorded.parent().is_some_and(|recorded| parent != Some(recorded)) { return Err(parent_conflict()); }
    Ok(())
}

/// Refuse a stale selection before writing birth secrets or catalog references.
/// Only the eventual retention CAS acquires the child.
pub async fn require_fork_cut(store: &UnitStore, parent: Uuid, version: u64) -> Result<()> {
    fork_retention::require_cut(store, parent, version).await
}

/// Filtered projection retains the child before the first child file.
/// Neither a failed upload nor an absent birth object releases that obligation.
/// The birth record of the child goes before it. An attempt that stops here is then seen to have begun, so its timer ends the id
/// and its disposal knows the family. Without that the permanent register would list a database that is never born and never
/// ends, and each review of an erase of the family waits for one of the two.
pub async fn acquire_filtered_copy(store: &UnitStore, parent: Uuid, child: Uuid, version: u64) -> Result<()> {
    if child == parent { return Err(parent_conflict()); }
    require_birth_open(store, child, Some(parent)).await?;
    super::lineage_secrets::write_birth(store, child, parent).await?;
    fork_retention::admit(store, parent, child, version).await
}

/// Close old cuts in the same permanent register that acquires each child.
/// A lost response can be retried without lowering any floor.
pub async fn fence_forks(store: &UnitStore, parent: Uuid, floor: u64) -> Result<()> {
    fork_retention::fence(store, parent, floor).await
}

/// Publishes the child's birth before making it visible in the parent's child index.
pub async fn record_child(
    store: &UnitStore, parent: Uuid, child: Uuid, birth: Birth, t_birth_hi: Option<Timestamp>, born_on: BornOn,
) -> Result<()> {
    let Some(at) = birth.fork_at() else {
        return Err(Anomaly::from_code(crate::errors::FORK_PARENT_CONFLICT, "A declared-loss birth requires its inherited cut"));
    };
    record_parent(store, child, Parent { database: parent, birth, source_through: at, t_birth_hi, born_on }).await
}

/// Publishes a declared-loss birth at the inherited version before indexing the successor.
pub async fn record_loss(
    store: &UnitStore, lost: Uuid, successor: Uuid, source_through: u64, t_birth_hi: Option<Timestamp>, born_on: BornOn,
) -> Result<()> {
    record_parent(store, successor, Parent { database: lost, birth: Birth::DeclaredLoss, source_through, t_birth_hi, born_on }).await
}

async fn record_parent(store: &UnitStore, child: Uuid, born: Parent) -> Result<()> {
    if child == born.database {
        return Err(Anomaly::from_code(crate::errors::FORK_PARENT_CONFLICT, "A fork child needs a distinct parent"));
    }
    let mut accepted = born;
    edit(store, child, |lineage| {
        let recorded = lineage.born_of.filter(|recorded| recorded.is_birth(born));
        match lineage.membership().bear(born, recorded.is_some()) {
            Bearing::Spent => Err(unlinked()),
            Bearing::Other => Err(parent_conflict()),
            Bearing::Recorded => { accepted = recorded.unwrap_or(born); Ok(false) }
            Bearing::Record(next) => { lineage.decide(next); Ok(true) }
        }
    }).await?;
    let linked = change_child(store, accepted.database, child, ChildChange::Link(accepted)).await.map(drop);
    // A closed parent never linked this child and never will, so the birth is over. Its catalog reference would otherwise
    // keep the parent's files for a child that nothing bears.
    if let Err(refused) = &linked && refused.code == crate::errors::LINEAGE_UNLINKED && lineage(store, accepted.database).await?.closed {
        forget_child(store, accepted.database, child).await?;
    }
    linked
}

fn parent_conflict() -> Anomaly {
    Anomaly::from_code(crate::errors::FORK_PARENT_CONFLICT, "A fork child is already recorded under another parent")
}

fn still_linked() -> Anomaly {
    Anomaly::from_code(crate::errors::LINEAGE_MANIFEST, "A database still has children or open fork edges")
}

fn unlinked() -> Anomaly {
    Anomaly::from_code(crate::errors::LINEAGE_UNLINKED, "A child that was disposed or refused its birth cannot join a lineage")
}

/// Lets no new reader of `database` in, for good, by one conditional write of the register that admits every fork. Its
/// disposal does this before it asks who else reads ([`forks_of_closed`]). From here no edge opens on it, and only a child
/// whose own edge is still open links to it. An attempt whose edge was closed or pruned, before or after, is refused.
/// A link that was already promised is finished.
pub async fn close_to_readers(store: &UnitStore, database: Uuid) -> Result<()> {
    edit(store, database, |lineage| {
        let Some(next) = lineage.membership().close() else { return Ok(false) };
        lineage.decide(next);
        Ok(true)
    }).await?;
    settle_child_edit(store, database).await
}

/// Who was forked from a database.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Forks {
    /// The database still admits new forks, so no list of them is final.
    Open,
    /// A fork is under way: its edge or its link stands, so it may still be born.
    UnderWay,
    /// Every child that has not ended. No other one can follow.
    Born(BTreeSet<Uuid>),
}

async fn edge_blocks_closed_forks(store: &UnitStore, born: &BTreeSet<Uuid>, child: &str) -> Result<bool> {
    let Ok(child) = Uuid::parse_str(child) else { return Ok(closed_fork_edge_blocks(false, false, false)) };
    let in_born = born.contains(&child);
    let unlinked = if in_born { false } else { lineage(store, child).await?.unlinked };
    Ok(closed_fork_edge_blocks(true, in_born, unlinked))
}

/// The forks of `database` as its register says after [`close_to_readers`]. `RTDB.System.Compose.Lifecycle` proves that
/// whoever reads through it later is named here (`a_closed_database_gets_no_new_reader`).
pub async fn forks_of_closed(store: &UnitStore, database: Uuid) -> Result<Forks> {
    let observed = lineage(store, database).await?;
    let born = match closed_forks_gate(observed.closed, observed.unlinked, observed.has_pending_child_edit(), observed.live_children, observed.live_children) {
        ClosedForksGate::Open => return Ok(Forks::Open),
        ClosedForksGate::UnderWay => return Ok(Forks::UnderWay),
        ClosedForksGate::CheckEdges => children(store, database).await?,
    };
    // A child that left meanwhile makes the list shorter than the count, and the next pass reads again.
    if !matches!(closed_forks_gate(observed.closed, observed.unlinked, observed.has_pending_child_edit(), born.len() as u64, observed.live_children), ClosedForksGate::CheckEdges) {
        return Ok(Forks::UnderWay);
    }
    for child in observed.edges.keys() {
        if edge_blocks_closed_forks(store, &born, child).await? { return Ok(Forks::UnderWay); }
    }
    Ok(Forks::Born(born))
}

/// The databases born of one, as its register tells them ([`recorded_forks`]).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RecordedForks {
    /// Each with how it was born, or `None` while only its edge stands, so that nobody knows yet whether it will be.
    pub forks: BTreeMap<Uuid, Option<Parent>>,
    /// No edge opens on the database any more, which lasts.
    pub closed: bool,
}

async fn add_underway_recorded_forks(store: &UnitStore, under_way: BTreeSet<Uuid>, forks: &mut BTreeMap<Uuid, Option<Parent>>) -> Result<()> {
    for child in under_way {
        let already = forks.contains_key(&child);
        let refused = if already { false } else { lineage(store, child).await?.birth_refused() };
        if recorded_fork_underway_visible(already, refused) { forks.insert(child, None); }
    }
    Ok(())
}

/// Every database that was forked from `database` or succeeds it after a declared loss, and every one that an attempt under
/// way may still bear. One whose certified disposal unlinked it, or whose birth was refused for good, is not among them.
///
/// The edges and the pending link are read before the children. An edge goes only after its child is linked or refused, so an
/// attempt that opened its edge before this began is here, or ended without a child.
pub async fn recorded_forks(store: &UnitStore, database: Uuid) -> Result<RecordedForks> {
    let observed = lineage(store, database).await?;
    let mut forks = BTreeMap::new();
    let mut linked = 0;
    for child in indexed(store, database, CHILDREN).await? {
        let recorded = lineage(store, child).await?;
        let Some(parent) = recorded.born_of.filter(|parent| live_child_matches(recorded.unlinked, parent.database == database)) else { continue };
        linked += 1;
        if !recorded.birth_refused() { forks.insert(child, Some(parent)); }
    }
    let mut under_way = observed.edges.keys().map(|child| Uuid::parse_str(child).map_err(|_| malformed())).collect::<Result<BTreeSet<_>>>()?;
    match observed.child_edit {
        Some(edit) => { under_way.insert(edit.child); }
        // An unlink that ran meanwhile makes the listing shorter than the count, and so does an index that lost an entry.
        None if recorded_forks_incomplete(false, linked, observed.live_children) => return Err(Anomaly::from_code(Kind::Busy(BusyKind::Busy).code(),
            "The children of a database changed while they were listed")),
        None => {}
    }
    add_underway_recorded_forks(store, under_way, &mut forks).await?;
    Ok(RecordedForks { forks, closed: observed.opens_no_edge() })
}

/// Whether anything tells of a fork of `parent` as `child`: an attempt under way, a child that was linked, or a birth that was
/// refused for good. The parent's edges are read first, because an edge goes only after its child is linked or refused.
pub async fn names_fork(store: &UnitStore, parent: Uuid, child: Uuid) -> Result<bool> {
    let observed = lineage(store, parent).await?;
    if observed.edges.contains_key(&edge_key(child)) || observed.child_edit.is_some_and(|edit| edit.child == child) { return Ok(true); }
    let own = lineage(store, child).await?;
    Ok(own.parent().is_some() || own.birth_refused())
}

/// Spends the id of a birth attempt that recorded its parent and stopped before its link, once the parent is closed and no
/// edge of the attempt is open: nothing can link it any more. Answers false, and changes nothing, for any other child.
pub async fn forget_unborn(store: &UnitStore, child: Uuid) -> Result<bool> {
    let recorded = lineage(store, child).await?;
    let Some(parent) = recorded.parent().filter(|_| !recorded.unlinked) else { return Ok(false) };
    match forks_of_closed(store, parent).await? {
        Forks::Born(born) if !born.contains(&child) => forget_child(store, parent, child).await,
        Forks::Born(_) | Forks::Open | Forks::UnderWay => Ok(false),
    }
}

/// Unlinks `child` for its certified disposal and spends its id, leaving the birth on its manifest for disposal retries.
/// Answers false, and changes nothing, while a child or an open edge still holds `child` itself: the disposal decided
/// before that one joined, and has to wait for it.
pub async fn forget_child(store: &UnitStore, parent: Uuid, child: Uuid) -> Result<bool> {
    change_child(store, parent, child, ChildChange::Unlink).await
}

/// Closes `database` to every further child and fork edge, unless something is linked to it. Answers whether it is closed
/// with nothing linked to it, which lasts: on a closed database only an open edge admits a child, and none is open.
/// The disposal calls it before it deletes the first object of the erase ledger. A child reads its ancestors' ledgers, so
/// one that a stalled attempt linked during or after that deletion could read a row whose erase is no longer listed. The
/// link and this are writes of one register: either the child is counted first and the ledger stays, or it is refused.
pub async fn close_to_children(store: &UnitStore, database: Uuid) -> Result<bool> {
    settle_child_edit(store, database).await?;
    let mut closed = false;
    edit(store, database, |lineage| {
        let found = lineage.membership();
        closed = found.closes();
        let Some(next) = found.close().filter(|_| closed) else { return Ok(false) };
        lineage.decide(next);
        Ok(true)
    }).await?;
    Ok(closed)
}

/// Spends the id of a database whose disposal found nothing linked to it, before its keys go: from here no child joins it
/// and no edge opens on it. Answers false while something is linked to it after all.
/// The id of a database that records a parent is spent only under an unlink on that parent's manifest
/// ([`forget_child`]), so no link of it can be finished there afterwards and count a child that has ended.
pub async fn spend(store: &UnitStore, database: Uuid) -> Result<bool> {
    settle_child_edit(store, database).await?;
    loop {
        if let Some(parent) = lineage(store, database).await?.parent() { return forget_child(store, parent, database).await; }
        // A birth attempt can still record a parent. The manifest admits that or this.
        let mut free = None;
        edit(store, database, |lineage| {
            let (answer, next) = match lineage.membership().spend_unborn() {
                Founding::Born => (None, None),
                Founding::Held => (Some(false), None),
                Founding::Spent => (Some(true), None),
                Founding::Spend(next) => (Some(true), Some(next)),
            };
            free = answer;
            let spends = next.is_some();
            if let Some(next) = next { lineage.decide(next); }
            Ok(spends)
        }).await?;
        if let Some(free) = free { return Ok(free); }
    }
}

/// Spends `child`'s id unless something is linked to it, and answers whether it is spent.
/// The child's manifest keeps the refusal of `unlink`, so every helper of that edit reads one answer.
async fn spend_unheld(store: &UnitStore, child: Uuid, unlink: Option<Uuid>) -> Result<bool> {
    let mut spent = false;
    edit(store, child, |recorded| {
        let decided = recorded.membership().spend(unlink.map(|unlink| unlink.as_u128()));
        spent = matches!(decided, Spending::Spent | Spending::Spend(_));
        match decided {
            Spending::Spend(next) | Spending::Refuse(next) => { recorded.decide(next); Ok(true) }
            Spending::Refused | Spending::Held | Spending::Spent => Ok(false),
        }
    }).await?;
    Ok(spent)
}

/// Finishes the link or unlink a stopped attempt left on `parent`'s manifest, if there is one. It holds `parent` until then.
pub async fn settle_child_edit(store: &UnitStore, parent: Uuid) -> Result<()> {
    if let Some(pending) = lineage(store, parent).await?.child_edit {
        finish_child_edit(store, parent, pending).await?;
    }
    Ok(())
}

/// Removes the index entries that name an ended child of `parent`. A helper of a link writes the entry and only then
/// reads the child again, so one that stopped in between leaves an entry after the unlink that removed it. No count holds
/// that entry, and an ended child joins no parent again, so it can go at any time.
pub async fn forget_ended_children(store: &UnitStore, parent: Uuid) -> Result<()> {
    for index in [LOSSES, CHILDREN] {
        for child in indexed(store, parent, index).await? {
            if lineage(store, child).await?.unlinked {
                rtdb_unit_store::passthrough::delete_missing_ok(store, child_entry(parent, index, child)?.key()).await?;
            }
        }
    }
    Ok(())
}

/// Links or unlinks `child`. Answers false only for an unlink that was refused because something holds `child`.
async fn change_child(store: &UnitStore, parent: Uuid, child: Uuid, change: ChildChange) -> Result<bool> {
    let register = manifest(parent);
    let mut backoff = store.cas_backoff();
    loop {
        backoff.wait().await;
        if let Some(answer) = try_child_change(store, &register, child, change).await? { return Ok(answer); }
    }
}

/// What a change of one child found on the register of its parent.
enum ChildStart {
    /// The register to swap in, which promises the edit.
    Started(Box<Lineage>, ChildEdit),
    /// Nothing is left to count. `listed` is whether the parent's index names the child.
    Settled { listed: bool },
    /// The parent is spent, so it counts no child.
    ParentSpent,
}

/// One attempt at [`change_child`]. `None` where the register of the parent has to be read again.
async fn try_child_change(store: &UnitStore, register: &Manifest, child: Uuid, change: ChildChange) -> Result<Option<bool>> {
    let observed = register.read(store).await?;
    let current = decode(observed.bytes.as_ref())?;
    if current.membership().ended() { return answer_ended_parent(change).map(Some); }
    if let Some(pending) = current.child_edit {
        finish_child_edit(store, register.database, pending).await?;
        return Ok(None);
    }
    let started = match change {
        ChildChange::Link(born) => {
            start_child_link(store, current, register.database, child, born).await?
        }
        ChildChange::Unlink => start_child_unlink(store, current, register.database, child).await?,
    };
    match started {
        ChildStart::Started(next, pending) => promise_child_edit(store, register, observed, *next, pending).await,
        ChildStart::Settled { listed } => settle_child_change(store, register, observed, child, change, listed).await,
        ChildStart::ParentSpent => spend_unheld(store, child, None).await.map(Some),
    }
}

fn answer_ended_parent(change: ChildChange) -> Result<bool> {
    match ended_parent_outcome(matches!(change, ChildChange::Link(_))) {
        EndedParentOutcome::RejectUnlinked => Err(unlinked()),
        EndedParentOutcome::AlreadyUnlinked => Ok(true),
    }
}

async fn start_child_link(store: &UnitStore, mut current: Lineage, parent: Uuid, child: Uuid, born: Parent) -> Result<ChildStart> {
    let change = ChildChange::Link(born);
    let present = contains(store, &child_entry(parent, CHILDREN, child)?).await?;
    let recorded = lineage(store, child).await?;
    if !lineage_w29_step::may_link(born.database == parent, recorded.joins(born)) { return Err(unlinked()); }
    let started = if present { None } else {
        // The swap that promises the edit tests this read, so the edge is open when the link starts.
        if !current.membership().admits(current.edges.contains_key(&edge_key(child))) { return Err(unlinked()); }
        let started = begin_child_edit(store, &mut current, child, change, present)?.ok_or_else(unlinked)?;
        // Register before promising a helpable link. A refused cut must
        // never leave an edit that every future helper would have to refuse.
        fork_retention::admit(store, parent, child, born.source_through).await?;
        Some(started)
    };
    Ok(match started {
        Some(pending) => ChildStart::Started(Box::new(current), pending),
        None => ChildStart::Settled { listed: present },
    })
}

/// The child may still promise the link it recorded. The unlink counts it first, so that both take turns on the manifest of
/// the parent. A spent parent takes no such promise and counts no child.
async fn start_child_unlink(store: &UnitStore, mut current: Lineage, parent: Uuid, child: Uuid) -> Result<ChildStart> {
    let listed = contains(store, &child_entry(parent, CHILDREN, child)?).await?;
    let recorded = lineage(store, child).await?;
    if lineage_w29_step::is_moot_unlink(recorded.unlinked, recorded.parent() == Some(parent)) {
        return Ok(ChildStart::Settled { listed });
    }
    Ok(match begin_child_edit(store, &mut current, child, ChildChange::Unlink, listed)? {
        Some(pending) => ChildStart::Started(Box::new(current), pending),
        None => ChildStart::ParentSpent,
    })
}

/// Swaps in the register that promises `pending`, and finishes it.
async fn promise_child_edit(
    store: &UnitStore, register: &Manifest, observed: Observed, current: Lineage, pending: ChildEdit,
) -> Result<Option<bool>> {
    if !register.swap(store, &observed, encode(store.keys().entropy().as_ref(), &current)?).await? { return Ok(None); }
    let finished = finish_child_edit(store, register.database, pending).await?;
    answer_child_change(matches!(pending.change, ChildChange::Link(_)), finished)
}

fn answer_child_change(link: bool, finished: Finished) -> Result<Option<bool>> {
    let (applied, withdrawn) = match finished {
        Finished::Applied => (true, false),
        Finished::Withdrawn => (false, true),
        Finished::Elsewhere => (false, false),
    };
    match lineage_w29_step::change_end(link, applied, withdrawn) {
        ChangeEnd::Applied => Ok(Some(true)),
        ChangeEnd::Refused => Err(unlinked()),
        ChangeEnd::Held => Ok(Some(false)),
        ChangeEnd::Again => Ok(None),
    }
}

/// Ends a change that has nothing to count, if the register of the parent still is what `observed` read.
async fn settle_child_change(
    store: &UnitStore, register: &Manifest, observed: Observed, child: Uuid, change: ChildChange, listed: bool,
) -> Result<Option<bool>> {
    // The index can reflect a newer, still pending edit than the manifest that was read before it.
    if !register.is_current(store, &observed).await? { return Ok(None); }
    if lineage_w29_step::takes_entries(matches!(change, ChildChange::Link(_)), listed) {
        delete_child_entries(store, register.database, child).await?;
    }
    Ok(Some(true))
}

/// Starts `change` of `child` on the parent read as `current`, which counts the child already if it was `counted`.
/// `None` when the parent is spent.
fn begin_child_edit(
    store: &UnitStore, current: &mut Lineage, child: Uuid, change: ChildChange, counted: bool,
) -> Result<Option<ChildEdit>> {
    let started = ChildEdit { id: fresh_uuid(store.keys().entropy().as_ref())?, child, change };
    match current.membership().begin(started, counted) {
        Beginning::Begin(next) => { current.decide(next); Ok(Some(started)) }
        Beginning::Spent => Ok(None),
        Beginning::Busy | Beginning::Full => Err(malformed()),
    }
}

async fn run_child_edit_act(
    store: &UnitStore, parent: Uuid, pending: ChildEdit, act: child_edit_run::Act<(Observed, Lineage)>,
) -> std::result::Result<child_edit_run::Told<(Observed, Lineage), Anomaly>, Infallible> {
    Ok(match child_edit_act(store, parent, pending, act).await {
        Ok(told) => told,
        Err(error) => child_edit_run::Told::Failed(error),
    })
}

fn decide_child_edit_end(end: std::result::Result<Finished, child_edit_run::Unfinished<Anomaly>>) -> Result<Option<Finished>> {
    let (ok, moved, unsettled) = match &end {
        Ok(_) => (true, false, false),
        Err(child_edit_run::Unfinished::Moved) => (false, true, false),
        Err(child_edit_run::Unfinished::Unsettled) => (false, false, true),
        Err(child_edit_run::Unfinished::Failed(_)) => (false, false, false),
    };
    match (finish_edit_step(ok, moved, unsettled), end) {
        (FinishEditStep::ReturnOk, Ok(finished)) => Ok(Some(finished)),
        (FinishEditStep::RetryMoved, _) => Ok(None),
        (FinishEditStep::FailMalformed, _) => Err(malformed()),
        (FinishEditStep::FailPropagate, Err(child_edit_run::Unfinished::Failed(error))) => Err(error),
        _ => Err(malformed()),
    }
}

/// Finishes `pending` whatever became of its child, so an edit never outlives the attempt that made it. A birth attempt
/// can read its child, stop through the whole disposal of that child and then start the link: that link is withdrawn,
/// where a refusal would hold the parent for ever. [`child_edit_run`] decides each attempt.
async fn finish_child_edit(store: &UnitStore, parent: Uuid, pending: ChildEdit) -> Result<Finished> {
    let link = matches!(pending.change, ChildChange::Link(_));
    let mut backoff = store.cas_backoff();
    loop {
        backoff.wait().await;
        let port = |act| run_child_edit_act(store, parent, pending, act);
        let Ok(end) = drive(child_edit_run::begin(link), port).await;
        if let Some(finished) = decide_child_edit_end(end)? { return Ok(finished); }
    }
}

/// Carries out one act of [`child_edit_run`]. An error says nothing of whether a write landed.
async fn child_edit_act(
    store: &UnitStore, parent: Uuid, pending: ChildEdit, act: child_edit_run::Act<(Observed, Lineage)>,
) -> Result<child_edit_run::Told<(Observed, Lineage), Anomaly>> {
    use child_edit_run::{Act, Told};
    let child = pending.child;
    Ok(match act {
        Act::Read => read_child_edit(store, parent, pending).await?,
        Act::Joins | Act::Enter | Act::JoinsStill => child_link_act(store, parent, pending, act).await?,
        Act::Spend => Told::Spent(spend_unheld(store, child, Some(pending.id)).await?),
        Act::Listed => Told::Listed(contains(store, &child_entry(parent, CHILDREN, child)?).await?),
        Act::Unlist => {
            delete_child_entries(store, parent, child).await?;
            Told::Unlisted
        }
        Act::Store((observed, mut current), how) => {
            let next = current.membership().finish(how).ok_or_else(malformed)?;
            current.decide(next);
            Told::Stored(manifest(parent).swap(store, &observed, encode(store.keys().entropy().as_ref(), &current)?).await?)
        }
    })
}

async fn read_child_edit(
    store: &UnitStore, parent: Uuid, pending: ChildEdit,
) -> Result<child_edit_run::Told<(Observed, Lineage), Anomaly>> {
    let observed = manifest(parent).read(store).await?;
    let current = decode(observed.bytes.as_ref())?;
    Ok(if current.child_edit == Some(pending) {
        child_edit_run::Told::Pending((observed, current))
    } else {
        child_edit_run::Told::Elsewhere
    })
}

/// The acts that only a link has.
async fn child_link_act(
    store: &UnitStore, parent: Uuid, pending: ChildEdit, act: child_edit_run::Act<(Observed, Lineage)>,
) -> Result<child_edit_run::Told<(Observed, Lineage), Anomaly>> {
    use child_edit_run::{Act, Told};
    let child = pending.child;
    Ok(match (act, pending.change) {
        (Act::Joins | Act::JoinsStill, ChildChange::Link(born)) =>
            Told::Joins(born.database == parent && lineage(store, child).await?.joins(born)),
        (Act::Enter, ChildChange::Link(born)) => {
            // The link already recorded the permanent retention before its manifest CAS.
            if born.birth == Birth::DeclaredLoss {
                child_entry(parent, LOSSES, child)?.write(store, framed(FORMAT, b"")).await?;
            }
            child_entry(parent, CHILDREN, child)?.write(store, framed(FORMAT, b"")).await?;
            Told::Entered
        }
        (Act::Joins | Act::Enter | Act::JoinsStill, ChildChange::Unlink)
        | (Act::Read | Act::Spend | Act::Listed | Act::Unlist | Act::Store(..), _) => return Err(malformed()),
    })
}

async fn delete_child_entries(store: &UnitStore, parent: Uuid, child: Uuid) -> Result<()> {
    rtdb_unit_store::passthrough::delete_missing_ok(store, child_entry(parent, LOSSES, child)?.key()).await?;
    rtdb_unit_store::passthrough::delete_missing_ok(store, child_entry(parent, CHILDREN, child)?.key()).await
}

async fn edit(store: &UnitStore, database: Uuid, mut change: impl FnMut(&mut Lineage) -> Result<bool>) -> Result<()> {
    let manifest = manifest(database);
    let mut backoff = store.cas_backoff();
    loop {
        backoff.wait().await;
        let observed = manifest.read(store).await?;
        let mut lineage = decode(observed.bytes.as_ref())?;
        if !change(&mut lineage)? { return Ok(()); }
        if manifest.swap(store, &observed, encode(store.keys().entropy().as_ref(), &lineage)?).await? { return Ok(()); }
    }
}

/// What the lineage manifests record of `child`'s birth of `parent`, read from the domain store wherever either is
/// placed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChildBirth {
    /// A fork of `parent`'s publication at `at`, read as of `as_of` when its cut was a time.
    Forked { at: u64, as_of: Option<i64> },
    /// `parent`'s index does not list `child`, or `child` was born of it otherwise than by a fork: a declared loss's
    /// successor.
    NotForked,
    /// `parent`'s index lists `child`, but `child`'s own manifest, the only record of its cut, is not in this domain.
    Unrecorded,
}

/// [`ChildBirth`] of `child` from `parent`. A fork child is listed in `parent`'s manifest only after its own records
/// its birth, so a child `parent` does not list was never forked from it.
pub async fn child_birth(store: &UnitStore, parent: Uuid, child: Uuid) -> Result<ChildBirth> {
    if !contains(store, &child_entry(parent, CHILDREN, child)?).await? { return Ok(ChildBirth::NotForked); }
    let child = lineage(store, child).await?;
    if child.unlinked { return Ok(ChildBirth::NotForked); }
    Ok(match child.born_of {
        Some(Parent { database, birth: Birth::Fork { at, as_of } | Birth::BitemporalFork { at, as_of, .. }, .. }) if database == parent => ChildBirth::Forked { at, as_of },
        Some(_) => ChildBirth::NotForked,
        None => ChildBirth::Unrecorded,
    })
}

/// `database`'s manifest: its parent and its open edges.
pub async fn lineage(store: &UnitStore, database: Uuid) -> Result<Lineage> {
    decode(manifest(database).read(store).await?.bytes.as_ref())
}

/// Whether `database` still has a lineage manifest for active collection. A tombstone is none.
pub async fn exists(store: &UnitStore, database: Uuid) -> Result<bool> {
    let observed = manifest(database).read(store).await?;
    Ok(observed.bytes.is_some() && !decode(observed.bytes.as_ref())?.membership().ended())
}

/// The writer and worker both need every historical route, even through a removed parent.
pub async fn descendants(store: &UnitStore, database: Uuid) -> Result<Vec<Uuid>> {
    fork_retention::scope(store, database).await
}

/// Lists `database`, imported from a lost region, in the permanent register of `founder`, which was never born in this
/// storage domain. No fork of the founder happens here, so the register holds the imports of its family and nothing else.
pub(crate) async fn enter_import(store: &UnitStore, founder: Uuid, database: Uuid) -> Result<()> {
    fork_retention::register(store, founder, database).await
}

/// The retained route to the actual catalog source, nearest loss first.
/// Only the terminal edge may be a fork. A missing parent never completes a route.
#[derive(Debug, PartialEq, Eq)]
pub struct BirthPath {
    pub losses: Vec<Uuid>,
    pub terminal: Birth,
}

pub async fn birth_path(store: &UnitStore, successor: Uuid, source: Uuid, through: u64) -> Result<BirthPath> {
    if !lineage(store, successor).await?.birth_admitted() {
        return Err(unlinked());
    }
    let mut losses = Vec::new();
    let mut ancestry = Ancestry::of(store, successor);
    while let Some(Inherited { birth, .. }) = ancestry.parent().await? {
        if birth.source_through != through || birth.birth.fork_at().is_some_and(|at| at != through) {
            return Err(parent_conflict());
        }
        if birth.database == source {
            return Ok(BirthPath { losses, terminal: birth.birth });
        }
        if birth.birth != Birth::DeclaredLoss {
            return Err(parent_conflict());
        }
        losses.push(birth.database);
    }
    Err(Anomaly::from_code(crate::errors::FORK_EDGE_MISSING, "The birth path ends before its catalog source"))
}

/// The declared losses along a lineage, followed both ways from each of `seeds`: the predecessor whose loss bore it,
/// by its own manifest, and the children its loss index lists whose manifests record them born of it as
/// `DeclaredLoss`. The child's manifest and parent's index are written before the successor exists and both name it, so
/// no other object can place a database in a lineage through a loss, and both stay for as long as the successor does.
/// The predecessor is read from the manifest because a root need not name it: a successor of a fork that never flushed
/// is born on the fork parent's root, and one of an empty database on a root with no ancestors.
/// Refuses a listed successor whose manifest does not record the loss, and a lost database without a manifest.
/// A seed without a manifest reads as one that no loss bore. Only a reader that follows patches may ask this way: its
/// child can be read before it is registered, and a patch it misses leaves it at a punctured page. Whatever gathers
/// ledgers or erases asks [`chain_of`], [`links_of`] or [`recorded_links`].
pub async fn loss_links(store: &UnitStore, seeds: impl IntoIterator<Item = Uuid>) -> Result<LossLinks> {
    walk_losses(store, &BTreeMap::new(), seeds.into_iter().map(|seed| (seed, false)).collect()).await
}

/// What is known of a database's descent besides its own manifest. A manifest that is lost, or that was lost and written
/// again by a later child, says nothing, and the database would pass for a founder.
#[derive(Clone, Debug)]
pub struct Descent {
    ancestors: Vec<Uuid>,
    word: Word,
}

#[derive(Clone, Copy, Debug)]
enum Word {
    /// Its fold says whether it succeeds a loss.
    Fold { succeeds: bool },
    /// No fold was read. Its birth record says whether another database bore it.
    BirthRecord,
    /// Another database led to it. Its birth record has to say that no database of this storage domain bore it.
    Above,
}

impl Descent {
    /// `ancestors` nearest first and `succeeds` are what the database's own fold records.
    pub fn folded(ancestors: Vec<Uuid>, succeeds: Option<Uuid>) -> Self {
        Self { ancestors, word: Word::Fold { succeeds: succeeds.is_some() } }
    }

    /// For a database whose fold was not read.
    pub fn unfolded(ancestors: Vec<Uuid>) -> Self { Self { ancestors, word: Word::BirthRecord } }

    /// For an ancestor, with the ancestors behind it, or for the lost database of a loss.
    fn above(ancestors: Vec<Uuid>) -> Self { Self { ancestors, word: Word::Above } }

    /// Refuses where `own`, the manifest of `database`, records no birth and `database` was born of another database of
    /// this storage domain. The birth record is read only where the manifest records none and a founder is not certain.
    async fn require(&self, store: &UnitStore, database: Uuid, own: &Lineage) -> Result<()> {
        let recorded = own.born_of.is_some() || own.unlinked;
        if recorded || matches!(self.word, Word::Fold { succeeds: false } if self.ancestors.is_empty()) { return Ok(()); }
        self.require_birth_record(store, database, recorded).await
    }

    /// Asks the birth record of `database`, whose manifest says for certain neither that it was born nor that it was not.
    async fn require_birth_record(&self, store: &UnitStore, database: Uuid, recorded: bool) -> Result<()> {
        let origin = super::lineage_secrets::origin(store, database).await?;
        let (ancestors, abroad) = (!self.ancestors.is_empty(), origin == Some(Origin::Abroad));
        let born = match self.word {
            Word::Fold { succeeds } => chain::is_born_here(ancestors, succeeds, abroad),
            Word::BirthRecord => chain::is_born_here(ancestors, origin == Some(Origin::Member), abroad),
            Word::Above => chain::is_born_above(ancestors, origin == Some(Origin::Founder), abroad),
        };
        if chain::is_missing(born, recorded) { return Err(unrecorded()); }
        Ok(())
    }
}

/// `database` and every database whose erases reach it: the ancestors of `descent`, and what declared losses join to any
/// of them. An ancestor has a linked child and so a manifest: one that is not there refuses the chain. So does a manifest of
/// `database` that does not record the birth `descent` tells of, and one of a database above it that records no birth where
/// its birth record does not say that it has none: a later child writes a lost manifest again, without the birth.
pub async fn chain_of(store: &UnitStore, database: Uuid, descent: Descent) -> Result<Vec<Uuid>> {
    let lost = links_of(store, database, &descent).await?;
    Ok(std::iter::once(database).chain(through_losses(database, descent.ancestors, &lost)).collect())
}

/// The declared losses that [`chain_of`] crosses, refused alike.
pub async fn links_of(store: &UnitStore, database: Uuid, descent: &Descent) -> Result<LossLinks> {
    let seeds = std::iter::once((database, false)).chain(descent.ancestors.iter().map(|&ancestor| (ancestor, true))).collect();
    let mut told: BTreeMap<_, _> = descent.ancestors.iter().enumerate()
        .map(|(at, &ancestor)| (ancestor, Descent::above(descent.ancestors.iter().copied().skip(at + 1).collect()))).collect();
    told.insert(database, descent.clone());
    walk_losses(store, &told, seeds).await
}

/// [`loss_links`] from databases whose folds are not at hand. Refused where a seed's birth record says that another
/// database bore it and its manifest does not.
pub async fn recorded_links(store: &UnitStore, seeds: impl IntoIterator<Item = Uuid>) -> Result<LossLinks> {
    let told: BTreeMap<_, _> = seeds.into_iter().map(|seed| (seed, Descent::unfolded(Vec::new()))).collect();
    let pending = told.keys().map(|&seed| (seed, false)).collect();
    walk_losses(store, &told, pending).await
}

/// Refuses `database` where its birth record says that another database bore it and its manifest does not.
pub async fn require_recorded(store: &UnitStore, database: Uuid) -> Result<()> {
    Descent::unfolded(Vec::new()).require(store, database, &lineage(store, database).await?).await
}

/// The database that bore `database`, or `None` only where it is certain that none did. A manifest that is lost, or that was
/// lost and written again, records no birth, and that alone does not make a founder. `led_to` says that another database led
/// here, as a child does to its parent: then the birth record has to say that the family begins here.
pub async fn recorded_parent(store: &UnitStore, database: Uuid, led_to: bool) -> Result<Option<Uuid>> {
    let own = lineage(store, database).await?;
    let descent = if led_to { Descent::above(Vec::new()) } else { Descent::unfolded(Vec::new()) };
    descent.require(store, database, &own).await?;
    Ok(own.parent())
}

fn unrecorded() -> Anomaly {
    Anomaly::from_code(crate::errors::LINEAGE_MANIFEST, "A database of the lineage has no manifest, or one that does not record its birth")
}

/// Each pending database comes with whether something proves that its manifest was written. `told` has what is known of
/// the descent of some of them. Another one that a loss led to is asked like an ancestor.
async fn walk_losses(
    store: &UnitStore, told: &BTreeMap<Uuid, Descent>, mut pending: Vec<(Uuid, bool)>,
) -> Result<LossLinks> {
    let mut links = LossLinks::new();
    let mut seen = BTreeMap::new();
    while let Some((from, needed)) = pending.pop() {
        if let Some(&present) = seen.get(&from) {
            if chain::is_missing(needed, present) { return Err(unrecorded()); }
            continue;
        }
        let (present, own) = written_register(store, from).await?;
        if chain::is_missing(needed, present) { return Err(unrecorded()); }
        seen.insert(from, present);
        match told.get(&from) {
            Some(descent) => descent.require(store, from, &own).await?,
            None if needed => Descent::above(Vec::new()).require(store, from, &own).await?,
            None => {}
        }
        join_lost(from, &own, &mut links, &mut pending);
        join_successors(store, from, &mut links, &mut pending).await?;
    }
    Ok(links)
}

/// Whether the register of `database` was ever written, and what it says. One that was not says nothing.
async fn written_register(store: &UnitStore, database: Uuid) -> Result<(bool, Lineage)> {
    let observed = manifest(database).read(store).await?;
    Ok((observed.bytes.is_some(), decode(observed.bytes.as_ref())?))
}

/// Follows the declared loss that `from` succeeds, by its own register.
fn join_lost(from: Uuid, own: &Lineage, links: &mut LossLinks, pending: &mut Vec<(Uuid, bool)>) {
    let lost = own.born_of.filter(|born| born.birth == Birth::DeclaredLoss).map(|born| born.database);
    if let (Loss::Joins, Some(lost)) = (chain::loss(false, own.unlinked, lost.is_some()), lost) {
        links.insert((lost, from));
        pending.push((lost, true));
    }
}

/// Follows the successors that the index of `from` lists, each by its own register.
async fn join_successors(store: &UnitStore, from: Uuid, links: &mut LossLinks, pending: &mut Vec<(Uuid, bool)>) -> Result<()> {
    for child in indexed(store, from, LOSSES).await? {
        let successor = lineage(store, child).await?;
        let recorded = successor.born_of
            .is_some_and(|born| lineage_w29_step::records_loss(born.database == from, born.birth == Birth::DeclaredLoss));
        match chain::loss(true, successor.unlinked, recorded) {
            Loss::Joins => {
                links.insert((from, child));
                pending.push((child, true));
            }
            Loss::None => {}
            Loss::Broken => return Err(unrecorded()),
        }
    }
    Ok(())
}

/// Whether another database reads the erases of `successor` without being its descendant: one that was forked from a
/// database whose declared loss `successor` continues. [`loss_links`] leads such a fork to `successor` only while
/// `successor` stays linked to the lost database.
pub async fn read_beside_loss(store: &UnitStore, successor: Uuid) -> Result<bool> {
    let mut ancestry = Ancestry::of(store, successor);
    while let Some(Inherited { child: at, birth: Parent { database: lost, birth: Birth::DeclaredLoss, .. }, .. }) = ancestry.parent().await? {
        let linked = has_child(store, lost, at).await?;
        let manifest = lineage(store, lost).await?;
        // The edge of the successor's own birth can outlast the birth. It is no other reader.
        let own = edge_key(at);
        let others = manifest.edges.keys().any(|child| *child != own);
        if beside_loss::has_other_reader(manifest.live_children, linked, manifest.has_pending_child_edit(), others) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// `parent`'s fork edges, for tests here and in the writer.
#[doc(hidden)]
pub async fn edges(store: &UnitStore, parent: Uuid) -> Result<ForkEdges> {
    Ok(lineage(store, parent).await?.edges)
}

/// Ends `database`'s lineage and removes the flags it carries. No child of it is left then, and a fork finds the flags of
/// its ancestors in their registers ([`with_ancestors`]), so nobody needs them any more. Its register keeps the spent id
/// and any founder placement flag for good, and its own incidents stay.
/// Refuses while something is still linked to it.
pub async fn remove(store: &UnitStore, database: Uuid) -> Result<()> {
    if !spend(store, database).await? { return Err(still_linked()); }
    manifest(database).remove(store).await?;
    for index in [CHILDREN, LOSSES, BIRTH_ROOTS, unread::UNREAD_RELATIVES, owed_erase::OWED_ERASES] {
        for child in indexed(store, database, index).await? {
            rtdb_unit_store::passthrough::delete_missing_ok(store, child_entry(database, index, child)?.key()).await?;
        }
    }
    Ok(())
}


/// The lineage chain of `database` whose fold records `ancestors`: the ancestors nearest first, each followed by the
/// lost database ids whose declared successor it is and by the successors of any it lost, transitively, so that a
/// declared loss's successor and the forks taken of the lost database before the loss read each other's erases.
pub fn through_losses(database: Uuid, ancestors: Vec<Uuid>, lost: &LossLinks) -> Vec<Uuid> {
    let ancestors: Vec<u128> = ancestors.iter().map(Uuid::as_u128).collect();
    let mut links: Vec<(u128, u128)> = lost.iter().map(|(lost, successor)| (lost.as_u128(), successor.as_u128())).collect();
    chain::closure(database.as_u128(), &ancestors, &mut links).into_iter().map(Uuid::from_u128).collect()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rtdb_value::error::AnomalyCategory;

    use super::*;

    #[test]
    fn manifest_revisions_replay_from_the_injected_stream_and_refuse_missing_entropy() {
        use bijection_effects::{Entropy, EntropyFailed};
        use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};

        let revisions = |seed| {
            let runtime = DeterministicEffects::new(Seed(seed), FaultPlan::empty()).unwrap();
            let effects = runtime.effects();
            [(); 2].map(|_| encode(effects.entropy().as_ref(), &Lineage::default()).unwrap())
        };
        let pair = revisions(7);
        assert_ne!(pair[0], pair[1]);
        assert_eq!(pair, revisions(7));
        assert_ne!(pair, revisions(8));

        struct Refuse;
        impl Entropy for Refuse {
            fn fill_bytes(&self, _: &mut [u8]) -> std::result::Result<(), EntropyFailed> { Err(EntropyFailed) }
        }
        assert_eq!(encode(&Refuse, &Lineage::default()).unwrap_err().code, rtdb_effects::errors::ENTROPY);
    }

    const FORK: Birth = Birth::Fork { at: 7, as_of: None };

    /// The children that a walk from `parent` hears of, with the position and the digest of the catalog.
    async fn told(store: &UnitStore, parent: Uuid) -> Vec<(Uuid, Option<(u64, [u8; 32])>)> {
        let births = live_birth_catalogs(store, parent).await.unwrap().into_value();
        births.into_iter().map(|birth| (birth.child, birth.catalog.map(|root| (root.at, root.digest)))).collect()
    }

    #[tokio::test]
    async fn never_placed_n1_lineage_bytes_match_the_golden_manifest() {
        let store = rtdb_unit_store::memory::units();
        let [founder, child] = [1, 2].map(Uuid::from_u128);
        super::super::lineage_secrets::write_birth(&store, founder, founder).await.unwrap();
        assert!(!exists(&store, founder).await.unwrap());
        open_birth_edge(&store, founder, child, 9_000, Uuid::from_u128(1), i64::MAX, None).await.unwrap();
        assert!(!close_edge(&store, founder, child).await.unwrap(), "the attempt may still bear the child");
        withdraw_edge(&store, founder, child).await.unwrap();
        let register = manifest(founder);
        let first = register.read(&store).await.unwrap();
        let first_bytes = first.bytes.as_ref().unwrap();
        assert_eq!(first_bytes[0], FORMAT);
        let decoded = decode(Some(first_bytes)).unwrap();
        assert_eq!(decoded, Lineage::default());

        // A second open/close cycle returns to the same logical Lineage but writes a fresh
        // manifest write identity so S3 ETag / byte comparison never aliases A->B->A.
        open_birth_edge(&store, founder, child, 9_500, Uuid::from_u128(1), i64::MAX, None).await.unwrap();
        assert!(!close_edge(&store, founder, child).await.unwrap(), "the attempt may still bear the child");
        withdraw_edge(&store, founder, child).await.unwrap();
        let second = register.read(&store).await.unwrap();
        assert_ne!(first.bytes, second.bytes);
        assert!(!register.is_current(&store, &first).await.unwrap());
    }

    /// The family record of a founder is create-only, so no attempt of another family bears it later. An attempt writes that
    /// record before its catalog reference and before it records a parent.
    #[tokio::test]
    async fn a_founder_is_never_born_as_a_fork_of_another_family() {
        let store = rtdb_unit_store::memory::units();
        let [founder, other] = [1, 2].map(Uuid::from_u128);
        for database in [founder, other] {
            super::super::lineage_secrets::write_birth(&store, database, database).await.unwrap();
        }
        assert!(super::super::lineage_secrets::write_birth(&store, founder, other).await.is_err());
        assert_eq!(super::super::lineage_secrets::lineage_of(&store, founder).await.unwrap(), founder);
    }

    #[tokio::test]
    async fn a_birth_witness_survives_edge_closure_and_republication() {
        let store = rtdb_unit_store::memory::units();
        let [parent, child, successor] = [1, 2, 3].map(Uuid::from_u128);
        open_birth_edge(&store, parent, child, 9_000, Uuid::from_u128(1), i64::MAX, None).await.unwrap();
        record_child(&store, parent, child, FORK, Some(Timestamp(200)), BornOn::default()).await.unwrap();
        assert!(close_edge(&store, parent, child).await.unwrap());
        record_child(&store, parent, child, FORK, Some(Timestamp(400)), BornOn::default()).await.unwrap();
        let birth = lineage(&store, child).await.unwrap().born_of.unwrap();
        assert_eq!(birth.t_birth_hi, Some(Timestamp(200)));
        assert!(edges(&store, parent).await.unwrap().is_empty());

        record_loss(&store, child, successor, 9, Some(Timestamp(800)), BornOn::default()).await.unwrap();
        let loss = lineage(&store, successor).await.unwrap().born_of.unwrap();
        assert_eq!(loss.birth, Birth::DeclaredLoss);
        assert_eq!(loss.t_birth_hi, Some(Timestamp(800)));
    }

    /// P6-07 (unrun): the child's manifest orders a refusal against an admission. The one that comes second changes nothing.
    #[tokio::test]
    async fn a_birth_is_either_admitted_or_refused_and_a_refusal_never_drops_an_admitted_reference() {
        let store = rtdb_unit_store::memory::units();
        let [parent, born, unborn, other] = [1, 2, 3, 4].map(Uuid::from_u128);
        for child in [born, unborn] {
            super::super::lineage_secrets::write_birth(&store, child, parent).await.unwrap();
            reference_birth_root(&store, parent, child, 7, [9; 32]).await.unwrap();
        }
        record_child(&store, parent, born, FORK, None, BornOn::default()).await.unwrap();

        assert!(!refuse_birth(&store, parent, born).await.unwrap());
        assert_eq!(birth_root_reference(&store, parent, born).await.unwrap(), Some((7, [9; 32])));
        assert!(has_child(&store, parent, born).await.unwrap());
        require_birth_open(&store, born, Some(parent)).await.unwrap();
        let conflict = require_birth_open(&store, born, Some(other)).await.unwrap_err();
        assert_eq!(conflict.code, crate::errors::FORK_PARENT_CONFLICT);

        assert!(refuse_birth(&store, parent, unborn).await.unwrap());
        assert_eq!(birth_root_reference(&store, parent, unborn).await.unwrap(), None);
        assert!(!super::super::lineage_secrets::has_birth(&store, unborn).await.unwrap());
        for late in [
            record_child(&store, parent, unborn, FORK, None, BornOn::default()).await,
            record_loss(&store, parent, unborn, 7, None, BornOn::default()).await,
            require_birth_open(&store, unborn, Some(parent)).await,
        ] {
            assert_eq!(late.unwrap_err().code, crate::errors::LINEAGE_UNLINKED);
        }
        assert!(!has_child(&store, parent, unborn).await.unwrap());
    }

    /// (unrun): a finished disposal spends the id in the register every birth decides in, so an attempt that outlived the
    /// disposal can neither bear the id again nor leave its parent a child that no disposal would ever remove.
    #[tokio::test]
    async fn an_id_whose_disposal_finished_is_never_born_again() {
        let store = rtdb_unit_store::memory::units();
        let [parent, child, founder] = [1, 2, 3].map(Uuid::from_u128);
        record_child(&store, parent, child, FORK, None, BornOn::default()).await.unwrap();
        forget_child(&store, parent, child).await.unwrap();
        remove(&store, child).await.unwrap();
        // The founder never forked, so it never had a manifest.
        remove(&store, founder).await.unwrap();

        for (spent, other) in [(child, 4), (founder, 5)].map(|(spent, other)| (spent, Uuid::from_u128(other))) {
            assert!(!exists(&store, spent).await.unwrap());
            for late in [
                require_birth_open(&store, spent, None).await,
                require_birth_open(&store, spent, Some(parent)).await,
                record_child(&store, parent, spent, FORK, None, BornOn::default()).await,
                record_loss(&store, parent, spent, 7, None, BornOn::default()).await,
                record_child(&store, spent, other, FORK, None, BornOn::default()).await,
                open_birth_edge(&store, spent, other, 1, Uuid::from_u128(1), i64::MAX, None).await,
                open_birth_edge(&store, spent, other, 1, Uuid::from_u128(9), 2, None).await,
            ] {
                assert_eq!(late.unwrap_err().code, crate::errors::LINEAGE_UNLINKED);
            }
        }
        assert!(!lineage(&store, parent).await.unwrap().has_live_children());
        remove(&store, parent).await.unwrap();
    }

    /// P6-07 (unrun): a settlement that stopped after its refusal, or a stalled attempt that wrote its reference again,
    /// leaves what the next settlement removes.
    #[tokio::test]
    async fn an_interrupted_birth_refusal_is_completed_by_the_next() {
        let store = rtdb_unit_store::memory::units();
        let [parent, child] = [1, 2].map(Uuid::from_u128);
        for _ in 0..2 {
            super::super::lineage_secrets::write_birth(&store, child, parent).await.unwrap();
            reference_birth_root(&store, parent, child, 7, [9; 32]).await.unwrap();
            assert!(refuse_birth(&store, parent, child).await.unwrap());
            assert!(lineage(&store, child).await.unwrap().birth_refused());
            assert!(birth_root_references(&store, parent).await.unwrap().is_empty());
            assert!(!super::super::lineage_secrets::has_birth(&store, child).await.unwrap());
        }
    }

    #[test]
    fn a_lineage_manifest_of_an_earlier_format_is_refused() {
        let valid = encode(rtdb_effects::system::entropy().as_ref(), &Lineage::default()).unwrap();
        assert_eq!(decode(Some(&valid)).unwrap(), Lineage::default());
        for format in 0..FORMAT {
            assert_eq!(decode(Some(&framed(format, &valid[1..]))).unwrap_err().code, crate::errors::LINEAGE_MANIFEST_FORMAT);
        }
        assert_eq!(decode(Some(&framed(FORMAT, br#"{"write":1,"lineage":{}}"#))).unwrap_err().code, crate::errors::LINEAGE_MANIFEST);
    }

    fn lower(micros: i64) -> WitnessedLower { WitnessedLower::from_persisted_widened(Timestamp(micros)) }

    /// P7-07 (unrun): an attempt-owned birth edge is closed only by its own attempt token or after keeper expiry,
    /// while a newer retry's edge and an unexpired one remain.
    #[tokio::test]
    async fn a_birth_attempt_edge_is_closed_only_by_its_own_attempt_or_after_keeper_expiry() {
        let store = rtdb_unit_store::memory::units();
        let [parent, child, sibling, attempt_1, attempt_2, attempt_3] = [1, 2, 3, 11, 12, 13].map(Uuid::from_u128);
        open_birth_edge(&store, parent, child, 1_000, attempt_1, 5_000, None).await.unwrap();
        open_birth_edge(&store, parent, child, 2_000, attempt_2, 10_000, None).await.unwrap();
        assert_eq!(
            close_birth_edge(&store, parent, child, attempt_1, Some(lower(5_000))).await.unwrap(), AttemptEdge::Absent,
            "stale closer must not remove attempt 2",
        );
        assert!(edges(&store, parent).await.unwrap().contains_key(&edge_key(child)));

        open_birth_edge(&store, parent, sibling, 2_000, attempt_1, 10_001, None).await.unwrap();
        assert_eq!(settle_expired_edges(&store, parent, lower(9_999)).await.unwrap().closed, 0);
        assert!(!lineage(&store, child).await.unwrap().birth_refused());
        assert_eq!(settle_expired_edges(&store, parent, lower(10_000)).await.unwrap().closed, 1);
        assert!(lineage(&store, child).await.unwrap().birth_refused(), "the edge went after its birth was refused for good");
        let remaining = edges(&store, parent).await.unwrap();
        assert!(!remaining.contains_key(&edge_key(child)), "expired birth attempt edge is pruned");
        assert!(remaining.contains_key(&edge_key(sibling)), "an unexpired birth attempt edge is kept");

        open_birth_edge(&store, parent, child, 11_000, attempt_3, 20_000, None).await.unwrap();
        assert_eq!(close_birth_edge(&store, parent, child, attempt_3, None).await.unwrap(), AttemptEdge::Closed, "it is refused already");
        assert!(!edges(&store, parent).await.unwrap().contains_key(&edge_key(child)));
    }

    /// Unrun. The put of the birth object has no known outcome, the attempt gives up, and the object lands later: before the
    /// deadline of the edge the child is born and its object keeps the files, after it the child is never born.
    #[tokio::test]
    async fn an_edge_goes_only_after_its_birth_is_settled_and_a_late_root_object_makes_nothing() {
        let store = rtdb_unit_store::memory::units();
        let parent = Uuid::from_u128(1);
        let attempt = Uuid::from_u128(11);
        let lands = async |child| Passthrough::birth_root(child).unwrap().write(&store, Bytes::from_static(b"root")).await.map(drop).unwrap();
        for (child, in_time) in [(2, true), (3, false)] {
            let child = Uuid::from_u128(child);
            open_birth_edge(&store, parent, child, 1_000, attempt, 5_000, None).await.unwrap();
            record_child(&store, parent, child, FORK, None, BornOn::default()).await.unwrap();
            for witnessed in [None, Some(lower(4_999))] {
                assert_eq!(close_birth_edge(&store, parent, child, attempt, witnessed).await.unwrap(), AttemptEdge::Unsettled);
            }
            assert!(!close_edge(&store, parent, child).await.unwrap(), "a link without a root object keeps no file");
            assert!(edges(&store, parent).await.unwrap().contains_key(&edge_key(child)));

            if in_time { lands(child).await; }
            assert_eq!(close_birth_edge(&store, parent, child, attempt, Some(lower(5_000))).await.unwrap(), AttemptEdge::Closed);
            if !in_time { lands(child).await; }
            assert_eq!(confirm_birth(&store, child).await.is_ok(), in_time);
            assert_eq!(lineage(&store, child).await.unwrap().birth_refused(), !in_time);
            assert_eq!(record_child(&store, parent, child, FORK, None, BornOn::default()).await.is_ok(), in_time, "a retry finds the same answer");
        }
    }

    /// Unrun. The operator's retry bears the successor of a declared loss under the same id, so its edge outlives the deadline.
    #[tokio::test]
    async fn no_deadline_refuses_the_successor_of_a_declared_loss() {
        let store = rtdb_unit_store::memory::units();
        let [lost, successor, attempt] = [1, 2, 11].map(Uuid::from_u128);
        open_loss_edge(&store, lost, successor, 1_000, attempt, 5_000).await.unwrap();
        let expired = settle_expired_edges(&store, lost, lower(9_000)).await.unwrap();
        assert_eq!((expired.closed, expired.unsettled.len()), (0, 1), "it stays, and its caller says why");
        record_loss(&store, lost, successor, 7, None, BornOn::default()).await.unwrap();
        assert!(forget_child(&store, lost, successor).await.unwrap());
        assert_eq!(settle_expired_edges(&store, lost, lower(9_000)).await.unwrap().closed, 1);
    }

    /// P7-07 (unrun): a losing parent's reverse birth reference is reclaimed without releasing the winning parent's
    /// reference or birth secret, while a multi-hop declared-loss successor retains its root owner's reference.
    #[tokio::test]
    async fn a_disjoint_parent_loser_reference_is_reclaimed_without_touching_the_winning_child() {
        let store = rtdb_unit_store::memory::units();
        let [parent_a, parent_b, child, lost, successor] = [1, 2, 3, 4, 5].map(Uuid::from_u128);
        super::super::lineage_secrets::write_birth(&store, child, parent_b).await.unwrap();
        reference_birth_root(&store, parent_a, child, 7, [1; 32]).await.unwrap();
        reference_birth_root(&store, parent_b, child, 8, [2; 32]).await.unwrap();
        record_child(&store, parent_b, child, FORK, None, BornOn::default()).await.unwrap();

        assert!(!leads_to(&store, parent_a, child).await.unwrap());
        assert!(leads_to(&store, parent_b, child).await.unwrap());
        assert!(told(&store, parent_a).await.is_empty());
        assert_eq!(told(&store, parent_b).await, [(child, Some((8, [2; 32])))]);

        assert!(!refuse_birth(&store, parent_a, child).await.unwrap());
        assert_eq!(birth_root_reference(&store, parent_a, child).await.unwrap(), None);
        assert_eq!(birth_root_reference(&store, parent_b, child).await.unwrap(), Some((8, [2; 32])));
        assert!(super::super::lineage_secrets::has_birth(&store, child).await.unwrap());
        assert!(has_child(&store, parent_b, child).await.unwrap());

        // Control: an unflushed declared-loss successor of `lost` (forked from `parent_b`) still admits `parent_b`.
        record_child(&store, parent_b, lost, FORK, None, BornOn::default()).await.unwrap();
        record_loss(&store, lost, successor, 7, None, BornOn::default()).await.unwrap();
        reference_birth_root(&store, parent_b, successor, 7, [4; 32]).await.unwrap();
        assert!(leads_to(&store, parent_b, successor).await.unwrap());
        assert!(!refuse_birth(&store, parent_b, successor).await.unwrap());
        assert_eq!(birth_root_reference(&store, parent_b, successor).await.unwrap(), Some((7, [4; 32])));
    }

    async fn lose_register(store: &UnitStore, database: Uuid) {
        rtdb_unit_store::passthrough::delete_missing_ok(store, &manifest(database).key().unwrap()).await.unwrap();
    }

    /// The register of a living fork was lost, and a fork of that fork writes it again: it then has an open edge or a child
    /// and records no birth. A founder's register looks the same, so only the birth record tells the two apart.
    #[tokio::test]
    async fn a_fork_whose_register_was_lost_and_written_again_keeps_its_catalog() {
        let [parent, fork, later] = [1, 2, 3].map(Uuid::from_u128);
        for linked in [false, true] {
            let store = rtdb_unit_store::memory::units();
            for (database, bore) in [(parent, parent), (fork, parent)] {
                super::super::lineage_secrets::write_birth(&store, database, bore).await.unwrap();
            }
            reference_birth_root(&store, parent, fork, 7, [9; 32]).await.unwrap();
            record_child(&store, parent, fork, FORK, None, BornOn::default()).await.unwrap();
            lose_register(&store, fork).await;
            open_birth_edge(&store, fork, later, 9_000, Uuid::from_u128(9), i64::MAX, None).await.unwrap();
            if linked { record_child(&store, fork, later, FORK, None, BornOn::default()).await.unwrap(); }
            assert!(lineage(&store, fork).await.unwrap().born_of.is_none());

            assert!(!release_birth_root(&store, parent, fork).await.unwrap());
            assert!(!refuse_birth(&store, parent, fork).await.unwrap());
            assert_eq!(told(&store, parent).await, [(fork, Some((7, [9; 32])))]);

            let record = Passthrough::birth_record(fork).unwrap();
            rtdb_unit_store::passthrough::delete_missing_ok(&store, record.key()).await.unwrap();
            assert!(!release_birth_root(&store, parent, fork).await.unwrap(), "an absent record says nothing");
            record.write(&store, Bytes::from_static(b"unreadable")).await.unwrap();
            assert!(release_birth_root(&store, parent, fork).await.is_err());
            assert_eq!(birth_root_reference(&store, parent, fork).await.unwrap(), Some((7, [9; 32])));

            // Control: a founder in the same state reads no catalog of another database.
            reference_birth_root(&store, later, parent, 7, [9; 32]).await.unwrap();
            assert!(release_birth_root(&store, later, parent).await.unwrap());
        }
    }

    /// The register that was lost lies on the way to the catalog: a successor reads it through the database it replaced.
    #[tokio::test]
    async fn a_successor_keeps_the_catalog_beyond_a_register_that_was_lost_and_written_again() {
        let store = rtdb_unit_store::memory::units();
        let [parent, lost, successor, later, stranger, empty, heir] = [1, 2, 3, 4, 5, 6, 7].map(Uuid::from_u128);
        for (database, bore) in [
            (parent, parent), (lost, parent), (successor, lost), (stranger, stranger), (empty, empty), (heir, empty),
        ] {
            super::super::lineage_secrets::write_birth(&store, database, bore).await.unwrap();
        }
        record_child(&store, parent, lost, FORK, None, BornOn::default()).await.unwrap();
        reference_birth_root(&store, parent, successor, 7, [9; 32]).await.unwrap();
        record_loss(&store, lost, successor, 7, None, BornOn::default()).await.unwrap();
        lose_register(&store, lost).await;
        record_child(&store, lost, later, FORK, None, BornOn::default()).await.unwrap();

        assert!(leads_to(&store, parent, successor).await.unwrap());
        assert!(!release_birth_root(&store, parent, successor).await.unwrap());
        assert_eq!(told(&store, parent).await, [(lost, None), (successor, Some((7, [9; 32])))]);

        // Control: the chain ends at a founder, so nothing lies beyond it.
        record_loss(&store, empty, heir, 0, None, BornOn::default()).await.unwrap();
        reference_birth_root(&store, stranger, heir, 7, [9; 32]).await.unwrap();
        assert!(release_birth_root(&store, stranger, heir).await.unwrap());
    }

    /// Nobody wrote the lost register again, so the fork looks like an attempt that stopped before its admission. Its stored
    /// root tells that it was born.
    #[tokio::test]
    async fn a_fork_whose_register_was_lost_is_not_refused_as_an_unborn_attempt() {
        let store = rtdb_unit_store::memory::units();
        let [parent, born, stopped] = [1, 2, 3].map(Uuid::from_u128);
        for child in [born, stopped] {
            super::super::lineage_secrets::write_birth(&store, child, parent).await.unwrap();
            reference_birth_root(&store, parent, child, 7, [9; 32]).await.unwrap();
        }
        record_child(&store, parent, born, FORK, None, BornOn::default()).await.unwrap();
        Passthrough::birth_root(born).unwrap().write(&store, Bytes::from_static(b"birth")).await.unwrap();
        lose_register(&store, born).await;

        assert!(!refuse_birth(&store, parent, born).await.unwrap());
        assert!(!lineage(&store, born).await.unwrap().is_spent());
        assert_eq!(birth_root_reference(&store, parent, born).await.unwrap(), Some((7, [9; 32])));
        assert!(super::super::lineage_secrets::has_birth(&store, born).await.unwrap());
        assert!(refuse_birth(&store, parent, stopped).await.unwrap(), "no root: it was never born");
        assert_eq!(birth_root_reference(&store, parent, stopped).await.unwrap(), None);
    }

    /// Collection takes the birth root once the fork has published another, so only a root at a later cut is left to tell
    /// that the fork was born.
    #[tokio::test]
    async fn a_fork_whose_birth_root_was_collected_is_told_by_a_later_root() {
        let store = rtdb_unit_store::memory::units();
        let [parent, born] = [1, 2].map(Uuid::from_u128);
        super::super::lineage_secrets::write_birth(&store, born, parent).await.unwrap();
        reference_birth_root(&store, parent, born, 7, [9; 32]).await.unwrap();
        record_child(&store, parent, born, FORK, None, BornOn::default()).await.unwrap();
        Passthrough::misnamed_root(born, "00000000000000000012/00000000000000000003/cut").unwrap()
            .write(&store, Bytes::from_static(b"cut")).await.unwrap();
        lose_register(&store, born).await;

        assert!(!refuse_birth(&store, parent, born).await.unwrap());
        assert!(!lineage(&store, born).await.unwrap().is_spent());
        assert_eq!(birth_root_reference(&store, parent, born).await.unwrap(), Some((7, [9; 32])));
        assert!(super::super::lineage_secrets::has_birth(&store, born).await.unwrap());
    }

    #[tokio::test]
    async fn a_lineage_manifest_of_an_unknown_format_is_refused() {
        let store: Arc<UnitStore> = Arc::new(rtdb_unit_store::memory::units());
        let (parent, child) = (Uuid::from_u128(1), Uuid::from_u128(2));
        record_child(store.as_ref(), parent, child, FORK, None, BornOn::default()).await.unwrap();
        assert_eq!(children(store.as_ref(), parent).await.unwrap(), BTreeSet::from([child]));

        let other = manifest(Uuid::from_u128(3));
        let observed = other.read(store.as_ref()).await.unwrap();
        assert!(other.swap(store.as_ref(), &observed, framed(FORMAT + 1, b"{}")).await.unwrap());
        let refused = lineage(store.as_ref(), Uuid::from_u128(3)).await.unwrap_err();
        assert_eq!((refused.category(), refused.code.name), (AnomalyCategory::Unsupported, crate::errors::LINEAGE_MANIFEST_FORMAT.name));
    }

    /// A fork whose edge alone stands is told as under way, a linked one with its birth, and a disposed or refused one not at
    /// all.
    #[tokio::test]
    async fn the_recorded_forks_are_the_children_and_every_attempt_under_way() {
        let store = rtdb_unit_store::memory::units();
        let [parent, born, disposed, attempted, other] = [1, 2, 3, 4, 5].map(Uuid::from_u128);
        assert_eq!(recorded_forks(&store, parent).await.unwrap(), RecordedForks::default());
        record_child(&store, parent, born, FORK, None, BornOn::default()).await.unwrap();
        record_child(&store, parent, disposed, FORK, None, BornOn::default()).await.unwrap();
        record_child(&store, born, other, FORK, None, BornOn::default()).await.unwrap();
        open_birth_edge(&store, parent, attempted, 100, Uuid::from_u128(9), 1_000, None).await.unwrap();
        forget_child(&store, parent, disposed).await.unwrap();

        let recorded = recorded_forks(&store, parent).await.unwrap();
        assert!(!recorded.closed);
        assert_eq!(recorded.forks.keys().copied().collect::<Vec<_>>(), [born, attempted]);
        assert_eq!(recorded.forks[&born].map(|parent| parent.birth), Some(FORK));
        assert_eq!(recorded.forks[&attempted], None);
        for child in [born, disposed, attempted] { assert!(names_fork(&store, parent, child).await.unwrap(), "{child}"); }
        assert!(!names_fork(&store, parent, Uuid::from_u128(6)).await.unwrap());

        // The deadline of the edge refuses the birth for good.
        settle_expired_edges(&store, parent, lower(2_000)).await.unwrap();
        assert_eq!(recorded_forks(&store, parent).await.unwrap().forks.into_keys().collect::<Vec<_>>(), [born]);
        assert!(names_fork(&store, parent, attempted).await.unwrap(), "a birth that was refused for good is not one that never was");
    }

    #[tokio::test]
    async fn child_membership_counts_across_pages_and_disposal_deletes_the_index_entry() {
        let store = rtdb_unit_store::memory::units();
        let parent = Uuid::from_u128(1);
        for id in 2..=302 {
            record_child(&store, parent, Uuid::from_u128(id), FORK, None, BornOn::default()).await.unwrap();
        }
        let retired = Uuid::from_u128(130);
        record_child(&store, parent, retired, FORK, None, BornOn::default()).await.unwrap();
        assert_eq!(lineage(&store, parent).await.unwrap().live_children, 301);
        forget_child(&store, parent, retired).await.unwrap();
        forget_child(&store, parent, retired).await.unwrap();
        assert_eq!(record_child(&store, parent, retired, FORK, None, BornOn::default()).await.unwrap_err().code.name, "rtdb/lineage-unlinked");
        assert_eq!(lineage(&store, parent).await.unwrap().live_children, 300);
        assert_eq!(children(&store, parent).await.unwrap().len(), 300);
        assert_eq!(descendants(&store, parent).await.unwrap().len(), 301);
        assert!(has_child(&store, parent, Uuid::from_u128(302)).await.unwrap());
        assert!(!has_child(&store, parent, retired).await.unwrap());
        assert!(!contains(&store, &child_entry(parent, CHILDREN, retired).unwrap()).await.unwrap());
    }

    #[tokio::test]
    async fn retention_collapses_aliases_cycles_and_repeated_registrations() {
        let store = rtdb_unit_store::memory::units();
        let [root, a, b, c] = [4, 1, 2, 3].map(Uuid::from_u128);
        for (parent, child) in [(root, b), (root, a), (root, b), (a, b), (b, a), (b, root)] {
            fork_retention::register(&store, parent, child).await.unwrap();
        }
        let sealed = descendants(&store, root).await.unwrap();
        fork_retention::register(&store, a, c).await.unwrap();
        assert_eq!(descendants(&store, root).await.unwrap(), [a, b, c]);
        assert_eq!(sealed, [a, b]);
    }

    #[tokio::test]
    async fn first_erase_after_release_reaches_a_restored_grandchild_through_a_removed_parent() {
        let store = rtdb_unit_store::memory::units();
        let [issuer, child, restored] = [1, 2, 3].map(Uuid::from_u128);
        record_child(&store, issuer, child, FORK, None, BornOn::default()).await.unwrap();
        record_loss(&store, child, restored, 7, None, BornOn::default()).await.unwrap();
        for (parent, member) in [(child, restored), (issuer, child)] {
            hold_disposing_child(&store, parent, member).await.unwrap();
            forget_child(&store, parent, member).await.unwrap();
            remove(&store, member).await.unwrap();
            release_disposing_child(&store, parent, member).await.unwrap();
        }
        assert!(children(&store, issuer).await.unwrap().is_empty());
        assert!(disposing_children(&store, issuer).await.unwrap().is_empty());
        assert_eq!(descendants(&store, issuer).await.unwrap(), [child, restored]);
    }

    #[tokio::test]
    async fn delayed_link_write_and_later_registration_preserve_distinct_historical_routes() {
        let store = rtdb_unit_store::memory::units();
        let [issuer, child, other, later] = [1, 2, 3, 4].map(Uuid::from_u128);
        record_child(&store, issuer, child, FORK, None, BornOn::default()).await.unwrap();
        hold_disposing_child(&store, issuer, child).await.unwrap();
        forget_child(&store, issuer, child).await.unwrap();
        remove(&store, child).await.unwrap();
        release_disposing_child(&store, issuer, child).await.unwrap();
        assert_eq!(descendants(&store, issuer).await.unwrap(), [child]);
        fork_retention::register(&store, issuer, child).await.unwrap();
        assert_eq!(descendants(&store, issuer).await.unwrap(), [child]);
        assert!(children(&store, issuer).await.unwrap().is_empty());

        // The spent id joins no other parent. The routes the retention register recorded of it stay.
        assert_eq!(record_child(&store, other, child, FORK, None, BornOn::default()).await.unwrap_err().code, crate::errors::LINEAGE_UNLINKED);
        for (parent, member) in [(other, child), (child, later)] {
            fork_retention::register(&store, parent, member).await.unwrap();
        }
        for root in [issuer, other] {
            assert_eq!(descendants(&store, root).await.unwrap(), [child, later]);
        }
    }

    #[tokio::test]
    async fn an_interrupted_unlink_keeps_the_parent_until_the_count_is_settled() {
        let store = rtdb_unit_store::memory::units();
        let [parent, child] = [1, 2].map(Uuid::from_u128);
        record_loss(&store, parent, child, 7, None, BornOn::default()).await.unwrap();
        edit(&store, parent, |manifest| {
            manifest.child_edit = Some(ChildEdit { id: Uuid::from_u128(4), child, change: ChildChange::Unlink });
            Ok(true)
        }).await.unwrap();
        delete_child_entries(&store, parent, child).await.unwrap();
        assert!(lineage(&store, parent).await.unwrap().has_live_children());

        let (first, retry) = futures::join!(forget_child(&store, parent, child), forget_child(&store, parent, child));
        first.unwrap();
        retry.unwrap();
        assert!(!lineage(&store, parent).await.unwrap().has_live_children());
        assert!(indexed(&store, parent, LOSSES).await.unwrap().is_empty());
    }

    /// Unrun. The permanent register lists the child from here on, so its timer must see that the birth began.
    #[tokio::test]
    async fn a_filtered_copy_is_seen_to_have_begun_before_its_retention_stands() {
        use super::super::lineage_secrets;

        let store = rtdb_unit_store::memory::units();
        let [parent, child] = [1, 2].map(Uuid::from_u128);
        acquire_filtered_copy(&store, parent, child, 7).await.unwrap_err();
        assert!(fork_retention::scope(&store, parent).await.unwrap().is_empty(), "no retention without the family of the child");
        lineage_secrets::write_birth(&store, parent, parent).await.unwrap();
        acquire_filtered_copy(&store, parent, child, 7).await.unwrap();
        assert_eq!(fork_retention::scope(&store, parent).await.unwrap(), [child]);
        assert_eq!(lineage_secrets::lineage_of(&store, child).await.unwrap(), parent);
    }

    /// Leaves `parent` as a crash does right after the promise to link `child`.
    async fn stop_after_promising(store: &UnitStore, parent: Uuid, child: Uuid) {
        let born = Parent { database: parent, birth: FORK, source_through: 7, t_birth_hi: None, born_on: BornOn::default() };
        fork_retention::admit(store, parent, child, 7).await.unwrap();
        edit(store, parent, |manifest| {
            manifest.live_children += 1;
            manifest.child_edit = Some(ChildEdit { id: Uuid::from_u128(4), child, change: ChildChange::Link(born) });
            Ok(true)
        }).await.unwrap();
    }

    /// Unrun. A birth attempt read its child, stopped through the child's whole disposal, promised the link and crashed.
    #[tokio::test]
    async fn a_link_promised_to_an_ended_child_is_withdrawn_by_whoever_comes_next() {
        for next in 0..4 {
            let store = rtdb_unit_store::memory::units();
            let [parent, ended, other] = [1, 2, 3].map(Uuid::from_u128);
            record_child(&store, parent, ended, FORK, None, BornOn::default()).await.unwrap();
            forget_child(&store, parent, ended).await.unwrap();
            remove(&store, ended).await.unwrap();
            stop_after_promising(&store, parent, ended).await;
            // The stopped attempt may have written the entry before the child ended.
            child_entry(parent, CHILDREN, ended).unwrap().write(&store, framed(FORMAT, b"")).await.unwrap();

            let expected = match next {
                0 => { assert!(forget_child(&store, parent, ended).await.unwrap()); 0 }
                1 => { record_child(&store, parent, other, FORK, None, BornOn::default()).await.unwrap(); 1 }
                2 => { settle_child_edit(&store, parent).await.unwrap(); 0 }
                _ => {
                    assert_eq!(record_child(&store, parent, ended, FORK, None, BornOn::default()).await.unwrap_err().code, crate::errors::LINEAGE_UNLINKED);
                    remove(&store, parent).await.unwrap();
                    assert!(!exists(&store, parent).await.unwrap());
                    0
                }
            };
            let recorded = lineage(&store, parent).await.unwrap();
            assert_eq!((recorded.live_children, recorded.child_edit), (expected, None), "next {next}");
            assert!(!has_child(&store, parent, ended).await.unwrap(), "next {next}");
        }
    }

    /// Unrun. A helper of a link read the child, stopped while another helper finished the link and the child was disposed,
    /// wrote the index entry and crashed. Nothing on the manifest names the entry, so only the listing finds it.
    #[tokio::test]
    async fn an_entry_a_stopped_helper_left_for_an_ended_child_is_removed_and_a_live_childs_stays() {
        let store = rtdb_unit_store::memory::units();
        let [parent, ended, live] = [1, 2, 3].map(Uuid::from_u128);
        for child in [ended, live] { record_loss(&store, parent, child, 7, None, BornOn::default()).await.unwrap(); }
        assert!(forget_child(&store, parent, ended).await.unwrap());
        remove(&store, ended).await.unwrap();
        for index in [LOSSES, CHILDREN] {
            child_entry(parent, index, ended).unwrap().write(&store, framed(FORMAT, b"")).await.unwrap();
        }

        for _ in 0..2 { forget_ended_children(&store, parent).await.unwrap(); }
        for index in [LOSSES, CHILDREN] {
            assert_eq!(indexed(&store, parent, index).await.unwrap(), BTreeSet::from([live]), "{index}");
        }
        assert_eq!(lineage(&store, parent).await.unwrap().live_children, 1, "the count never held the entry");
    }

    /// Unrun. A disposal decides on one read of the register and spends the id later, so a link may land in between.
    #[tokio::test]
    async fn a_database_with_a_linked_child_is_not_spent_until_the_child_ends() {
        let store = rtdb_unit_store::memory::units();
        let [founder, middle, leaf] = [1, 2, 3].map(Uuid::from_u128);
        record_child(&store, founder, middle, FORK, None, BornOn::default()).await.unwrap();
        record_child(&store, middle, leaf, FORK, None, BornOn::default()).await.unwrap();
        for parent in [founder, middle] { assert!(!spend(&store, parent).await.unwrap()); }
        assert!(!forget_child(&store, founder, middle).await.unwrap());
        assert!(lineage(&store, middle).await.unwrap().birth_admitted());
        assert_eq!(children(&store, founder).await.unwrap(), BTreeSet::from([middle]));
        assert_eq!(lineage(&store, founder).await.unwrap().child_edit, None);

        for (parent, child) in [(middle, leaf), (founder, middle)] {
            assert!(forget_child(&store, parent, child).await.unwrap());
            // A crash here leaves the id spent, so the late link and the late edge are refused before the keys go.
            let late = Uuid::from_u128(child.as_u128() + 8);
            assert_eq!(record_child(&store, child, late, FORK, None, BornOn::default()).await.unwrap_err().code, crate::errors::LINEAGE_UNLINKED);
            assert_eq!(open_birth_edge(&store, child, late, 1, Uuid::from_u128(1), i64::MAX, None).await.unwrap_err().code, crate::errors::LINEAGE_UNLINKED);
            assert!(spend(&store, child).await.unwrap());
            remove(&store, child).await.unwrap();
        }
        assert!(spend(&store, founder).await.unwrap());
        assert_eq!(record_child(&store, founder, Uuid::from_u128(12), FORK, None, BornOn::default()).await.unwrap_err().code, crate::errors::LINEAGE_UNLINKED);
        assert!(spend(&store, founder).await.unwrap(), "a retried disposal finds its own mark");
        remove(&store, founder).await.unwrap();
    }

    /// Unrun. A birth attempt that stopped before its link leaves a child its parent never counted.
    #[tokio::test]
    async fn a_child_that_was_never_linked_is_spent_under_its_parents_manifest_and_leaves_the_count() {
        let store = rtdb_unit_store::memory::units();
        let [parent, child, leaf, sibling] = [1, 2, 3, 4].map(Uuid::from_u128);
        record_child(&store, parent, sibling, FORK, None, BornOn::default()).await.unwrap();
        edit(&store, child, |manifest| {
            manifest.born_of = Some(Parent { database: parent, birth: FORK, source_through: 7, t_birth_hi: None, born_on: BornOn::default() });
            Ok(true)
        }).await.unwrap();
        record_child(&store, child, leaf, FORK, None, BornOn::default()).await.unwrap();
        assert!(!spend(&store, child).await.unwrap(), "its own child holds it");
        assert_eq!(lineage(&store, parent).await.unwrap().live_children, 1);
        assert!(forget_child(&store, child, leaf).await.unwrap());

        let (first, second) = futures::join!(spend(&store, child), spend(&store, child));
        assert!(first.unwrap() && second.unwrap());
        assert_eq!(record_child(&store, parent, child, FORK, None, BornOn::default()).await.unwrap_err().code, crate::errors::LINEAGE_UNLINKED);
        stop_after_promising(&store, parent, child).await;
        settle_child_edit(&store, parent).await.unwrap();
        let recorded = lineage(&store, parent).await.unwrap();
        assert_eq!((recorded.live_children, recorded.child_edit), (1, None));
        assert_eq!(children(&store, parent).await.unwrap(), BTreeSet::from([sibling]));
    }

    /// Unrun. A disposal closes its database before it deletes the erase ledger that a child would read.
    #[tokio::test]
    async fn a_closed_database_takes_no_child_and_no_edge_and_one_with_a_child_is_never_closed() {
        let store = rtdb_unit_store::memory::units();
        let [parent, child, late, attempt] = [1, 2, 3, 4].map(Uuid::from_u128);
        record_child(&store, parent, child, FORK, None, BornOn::default()).await.unwrap();
        assert!(!close_to_children(&store, parent).await.unwrap(), "a linked child holds it open");
        assert!(forget_child(&store, parent, child).await.unwrap());
        open_birth_edge(&store, parent, late, 7, attempt, 9, None).await.unwrap();
        assert!(!close_to_children(&store, parent).await.unwrap(), "an open edge holds it open");
        withdraw_edge(&store, parent, late).await.unwrap();
        reference_birth_root(&store, parent, late, 7, [9; 32]).await.unwrap();

        assert!(close_to_children(&store, parent).await.unwrap());
        assert!(close_to_children(&store, parent).await.unwrap(), "a retried disposal finds its own mark");
        for refused in [
            open_birth_edge(&store, parent, late, 7, attempt, 9, None).await.unwrap_err(),
            record_child(&store, parent, late, FORK, None, BornOn::default()).await.unwrap_err(),
        ] {
            assert_eq!(refused.code, crate::errors::LINEAGE_UNLINKED);
        }
        assert!(!has_child(&store, parent, late).await.unwrap());
        assert_eq!(lineage(&store, parent).await.unwrap().live_children, 0);
        assert!(refuse_birth(&store, parent, late).await.unwrap(), "the refused child has ended, so its reference goes");
        assert_eq!(birth_root_reference(&store, parent, late).await.unwrap(), None);
        assert!(spend(&store, parent).await.unwrap());
    }

    /// Unrun. The link and the closing meet on one register, so exactly one of them wins.
    #[tokio::test]
    async fn a_link_that_races_the_closing_is_counted_or_refused() {
        let store = rtdb_unit_store::memory::units();
        let [parent, child] = [1, 2].map(Uuid::from_u128);
        let (closed, linked) = futures::join!(close_to_children(&store, parent), record_child(&store, parent, child, FORK, None, BornOn::default()));
        assert_ne!(closed.unwrap(), linked.is_ok());
        assert_eq!(has_child(&store, parent, child).await.unwrap(), linked.is_ok());
    }

    /// Unrun. One helper finds the child held and stops. The child is free by the time another helper looks.
    #[tokio::test]
    async fn every_helper_of_a_refused_unlink_reads_the_refusal() {
        let store = rtdb_unit_store::memory::units();
        let [parent, child, leaf] = [1, 2, 3].map(Uuid::from_u128);
        record_child(&store, parent, child, FORK, None, BornOn::default()).await.unwrap();
        record_child(&store, child, leaf, FORK, None, BornOn::default()).await.unwrap();
        let unlink = ChildEdit { id: Uuid::from_u128(4), child, change: ChildChange::Unlink };
        edit(&store, parent, |manifest| { manifest.child_edit = Some(unlink); Ok(true) }).await.unwrap();
        assert!(!spend_unheld(&store, child, Some(unlink.id)).await.unwrap());
        assert!(forget_child(&store, child, leaf).await.unwrap());

        assert_eq!(finish_child_edit(&store, parent, unlink).await.unwrap(), Finished::Withdrawn);
        assert_eq!(lineage(&store, parent).await.unwrap().live_children, 1, "the first helper may still finish the edit as refused");
        assert!(forget_child(&store, parent, child).await.unwrap(), "the next unlink asks again");
        assert_eq!(lineage(&store, parent).await.unwrap().live_children, 0);
    }

    #[tokio::test]
    async fn a_child_mutation_finishes_an_interrupted_birth_before_it_updates_the_count() {
        let store = rtdb_unit_store::memory::units();
        let [parent, first, second] = [1, 2, 3].map(Uuid::from_u128);
        let born = Parent { database: parent, birth: FORK, source_through: 7, t_birth_hi: None, born_on: BornOn::default() };
        edit(&store, first, |manifest| {
            manifest.born_of = Some(born);
            Ok(true)
        }).await.unwrap();
        fork_retention::admit(&store, parent, first, 7).await.unwrap();
        edit(&store, parent, |manifest| {
            manifest.live_children = 1;
            manifest.child_edit = Some(ChildEdit { id: Uuid::from_u128(4), child: first, change: ChildChange::Link(born) });
            Ok(true)
        }).await.unwrap();
        let before = descendants(&store, parent).await.unwrap();
        assert_eq!(before, [first]);
        let (retry, other) = futures::join!(record_child(&store, parent, first, FORK, None, BornOn::default()), record_child(&store, parent, second, FORK, None, BornOn::default()));
        retry.unwrap();
        other.unwrap();
        assert_eq!(descendants(&store, parent).await.unwrap(), [first, second]);
        assert_eq!(children(&store, parent).await.unwrap(), BTreeSet::from([first, second]));
        assert_eq!(lineage(&store, parent).await.unwrap().live_children, 2);
    }

    #[tokio::test]
    async fn of_writers_racing_different_manifests_from_one_read_exactly_one_wins_and_a_removed_manifest_keeps_only_the_spent_id() {
        let store = rtdb_unit_store::memory::units();
        let register = manifest(Uuid::from_u128(1));
        let observed = register.read(&store).await.unwrap();
        assert_eq!(observed.bytes, None);
        let [first, second, third] = [2, 3, 4].map(|database| encode(store.keys().entropy().as_ref(), &Lineage {
            born_of: Some(Parent { database: Uuid::from_u128(database), birth: FORK, source_through: 7, t_birth_hi: None, born_on: BornOn::default() }),
            ..Lineage::default()
        }).unwrap());
        let mut won = Vec::new();
        for bytes in [&first, &second, &third] {
            won.push(register.swap(&store, &observed, bytes.clone()).await.unwrap());
        }
        assert_eq!(won, [true, false, false], "a register is created once from an absent read");
        let current = register.read(&store).await.unwrap();
        assert_eq!(current.bytes, Some(first));
        assert!(!register.is_current(&store, &observed).await.unwrap());
        assert!(register.swap(&store, &current, second).await.unwrap());
        assert!(!register.swap(&store, &current, third).await.unwrap(), "a stale witness loses");
        register.remove(&store).await.unwrap();
        register.remove(&store).await.unwrap();
        assert!(lineage(&store, Uuid::from_u128(1)).await.unwrap().membership().ended());
        assert!(!exists(&store, Uuid::from_u128(1)).await.unwrap());
    }

    #[tokio::test]
    async fn a_format_3_manifest_without_the_children_counter_is_refused() {
        let store = rtdb_unit_store::memory::units();
        let parent = Uuid::from_u128(1);
        let register = manifest(parent);
        let observed = register.read(&store).await.unwrap();
        let old = framed(3, br#"{"born_of":null,"edges":{}}"#);
        assert!(register.swap(&store, &observed, old).await.unwrap());
        assert_eq!(lineage(&store, parent).await.unwrap_err().code, crate::errors::LINEAGE_MANIFEST_FORMAT);
    }

    #[tokio::test]
    async fn a_birth_root_reference_belongs_to_its_one_parent_edge() {
        let store = rtdb_unit_store::memory::units();
        let [parent, child, sibling, other] = [1, 2, 3, 4].map(Uuid::from_u128);
        reference_birth_root(&store, parent, child, 7, [1; 32]).await.unwrap();
        reference_birth_root(&store, parent, sibling, 8, [2; 32]).await.unwrap();
        reference_birth_root(&store, other, child, 9, [3; 32]).await.unwrap();

        assert!(!release_birth_root(&store, parent, child).await.unwrap(), "the child may still be born");
        assert!(refuse_birth(&store, parent, child).await.unwrap());
        assert_eq!(birth_root_references(&store, parent).await.unwrap().into_value(), BTreeMap::from([(sibling, (8, [2; 32]))]));
        assert_eq!(birth_root_references(&store, other).await.unwrap().into_value(), BTreeMap::from([(child, (9, [3; 32]))]));
    }

    /// Unrun. Another attempt writes the reference again with its own root, before and after its birth is refused. The collection
    /// of the parent keeps the root on which the child stands.
    #[tokio::test]
    async fn a_late_attempt_changes_neither_the_root_of_a_birth_nor_what_its_reference_keeps() {
        let store = rtdb_unit_store::memory::units();
        let [parent, child] = [1, 2].map(Uuid::from_u128);
        lineage_secrets::write_birth(&store, parent, parent).await.unwrap();
        lineage_secrets::write_birth(&store, child, parent).await.unwrap();
        let on = |at, digest| {
            let root = NamedRoot { owner: parent, at, digest };
            BornOn { source: Inherits::Root(root), borrowed: Some(root) }
        };
        reference_birth_root(&store, parent, child, 7, [2; 32]).await.unwrap();
        record_child(&store, parent, child, FORK, None, on(7, [2; 32])).await.unwrap();
        reference_birth_root(&store, parent, child, 5, [1; 32]).await.unwrap();
        let late = record_child(&store, parent, child, FORK, None, on(5, [1; 32])).await.unwrap_err();
        assert_eq!(late.code, crate::errors::FORK_PARENT_CONFLICT);
        assert!(!refuse_birth(&store, parent, child).await.unwrap());
        let stands = (7, [2; 32]);
        let unfinished = |lineage: Lineage| lineage.unfinished_birth_on(parent).map(|root| (root.at, root.digest));
        assert_eq!(unfinished(lineage(&store, child).await.unwrap()), Some(stands), "a retry takes this root");
        assert_eq!(unfinished(lineage(&store, parent).await.unwrap()), None);
        assert_eq!(birth_root_reference(&store, parent, child).await.unwrap(), Some(stands));
        assert_eq!(birth_root_references(&store, parent).await.unwrap().into_value(), BTreeMap::from([(child, stands)]));
        assert_eq!(told(&store, parent).await, [(child, Some(stands))]);
        assert_eq!(incoming_birth_catalog(&store, child).await.unwrap(), Some((parent, stands)));
        record_child(&store, parent, child, FORK, Some(Timestamp(9)), on(7, [2; 32])).await.unwrap();
        assert_eq!(lineage(&store, child).await.unwrap().born_of.unwrap().t_birth_hi, None, "a retry is the same birth");
    }

    /// Unrun. Each record of a birth is lost in turn. The parent still hears of the child, by the catalog that the register names, and
    /// the child of its owner. A child without its register is refused instead of passing for a founder.
    #[tokio::test]
    async fn a_birth_that_lost_one_record_is_still_told_from_both_ends() {
        let [parent, child] = [1, 2].map(Uuid::from_u128);
        let root = NamedRoot { owner: parent, at: 7, digest: [9; 32] };
        for lost in [None, Some(LostRecord::Reference), Some(LostRecord::ListEntry), Some(LostRecord::BirthRecord), Some(LostRecord::Register)] {
            let store = rtdb_unit_store::memory::units();
            lineage_secrets::write_birth(&store, parent, parent).await.unwrap();
            lineage_secrets::write_birth(&store, child, parent).await.unwrap();
            reference_birth_root(&store, parent, child, 7, [9; 32]).await.unwrap();
            let born_on = BornOn { source: Inherits::Root(root), borrowed: Some(root) };
            record_child(&store, parent, child, FORK, None, born_on).await.unwrap();
            Passthrough::birth_root(child).unwrap().write(&store, Bytes::from_static(b"birth")).await.unwrap();
            settle_birth(&store, parent, child, false).await.unwrap().unwrap();
            match lost {
                None => {}
                Some(LostRecord::Register) => lose_register(&store, child).await,
                Some(LostRecord::Reference) => withdraw_birth_root(&store, parent, child).await.unwrap(),
                Some(LostRecord::ListEntry) => delete_child_entries(&store, parent, child).await.unwrap(),
                Some(LostRecord::BirthRecord) => lineage_secrets::forget_birth(&store, child).await.unwrap(),
            }
            let births = live_birth_catalogs(&store, parent).await.unwrap().into_value();
            assert_eq!(births, [LiveBirth { child, catalog: Some(root), lost }]);
            let mut walk = BirthWalk::begin();
            let mut paged = BTreeSet::new();
            while let Some(page) = live_birth_catalogs_page(&store, parent, &mut walk).await.unwrap() {
                paged.extend(page.into_iter().map(|birth| (birth.child, birth.catalog.map(|root| root.at))));
            }
            if lost == Some(LostRecord::Register) {
                assert!(paged.contains(&(child, Some(7))), "{paged:?}");
                assert_eq!(incoming_birth(&store, child).await.unwrap_err().code, crate::errors::LINEAGE_REGISTER_LOST);
                withdraw_birth_root(&store, parent, child).await.unwrap();
                assert_eq!(told(&store, parent).await, [(child, None)], "nobody knows the catalog");
            } else {
                assert_eq!(paged, BTreeSet::from([(child, Some(7))]));
                assert_eq!(incoming_birth(&store, child).await.unwrap(), Some(IncomingBirth { catalog: root, lost: lost == Some(LostRecord::Reference) }));
            }
        }
    }

    #[tokio::test]
    async fn a_birth_root_reference_has_one_form_and_every_other_is_refused() {
        let store = rtdb_unit_store::memory::units();
        let parent = Uuid::from_u128(1);
        reference_birth_root(&store, parent, Uuid::from_u128(2), 7, [9; 32]).await.unwrap();
        let entry = child_entry(parent, BIRTH_ROOTS, Uuid::from_u128(2)).unwrap();
        let written = store.read_object(entry.key(), ObjectRead::Fresh).await.unwrap();
        assert_eq!(written, [&[2_u8][..], &7_u64.to_be_bytes(), &[9; 32]].concat());
        for (child, body) in [(3, &written[1..40]), (4, &[&written[1..], &[0]].concat()[..]), (5, &[][..])] {
            let child = Uuid::from_u128(child);
            child_entry(parent, BIRTH_ROOTS, child).unwrap().write(&store, framed(BIRTH_ROOT_FORMAT, body)).await.unwrap();
            assert_eq!(birth_root_reference(&store, parent, child).await.unwrap_err().code, crate::errors::LINEAGE_MANIFEST);
        }
    }

    #[tokio::test]
    async fn a_reverse_birth_reference_that_can_disappear_at_first_publish_is_refused() {
        let store = rtdb_unit_store::memory::units();
        let [parent, child] = [1, 2].map(Uuid::from_u128);
        child_entry(parent, BIRTH_ROOTS, child).unwrap().write(&store, framed(1, &[0; 40])).await.unwrap();
        assert_eq!(birth_root_references(&store, parent).await.unwrap_err().code, crate::errors::FORK_ROOT_REFERENCE_FORMAT);
    }

    #[tokio::test]
    async fn a_format_2_manifest_with_embedded_children_is_refused() {
        let store: Arc<UnitStore> = Arc::new(rtdb_unit_store::memory::units());
        let child = Uuid::from_u128(2);
        let old = manifest(child);
        let observed = old.read(store.as_ref()).await.unwrap();
        let body = br#"{"born_of":{"database":"00000000-0000-0000-0000-000000000001","birth":{"Fork":{"at":7,"as_of":null}}},"children":[],"edges":{}}"#;
        assert!(old.swap(store.as_ref(), &observed, framed(2, body)).await.unwrap());
        let refused = lineage(store.as_ref(), child).await.unwrap_err();
        assert_eq!((refused.category(), refused.code.name), (AnomalyCategory::Unsupported, crate::errors::LINEAGE_MANIFEST_FORMAT.name));
    }

    #[tokio::test]
    async fn a_childs_birth_is_its_fork_cut_only_when_both_manifests_record_the_fork() {
        let store: Arc<UnitStore> = Arc::new(rtdb_unit_store::memory::units());
        let [parent, forked, as_of, successor, stranger, unrecorded] = [1, 2, 3, 4, 5, 6].map(Uuid::from_u128);
        record_child(store.as_ref(), parent, forked, Birth::Fork { at: 7, as_of: None }, None, BornOn::default()).await.unwrap();
        record_child(store.as_ref(), parent, as_of, Birth::Fork { at: 7, as_of: Some(650) }, None, BornOn::default()).await.unwrap();
        record_loss(store.as_ref(), parent, successor, 5, None, BornOn::default()).await.unwrap();
        record_child(store.as_ref(), stranger, Uuid::from_u128(7), FORK, None, BornOn::default()).await.unwrap();
        child_entry(parent, CHILDREN, unrecorded).unwrap().write(store.as_ref(), framed(FORMAT, b"")).await.unwrap();

        let birth = |child| child_birth(store.as_ref(), parent, child);
        assert_eq!(birth(forked).await.unwrap(), ChildBirth::Forked { at: 7, as_of: None });
        assert_eq!(birth(as_of).await.unwrap(), ChildBirth::Forked { at: 7, as_of: Some(650) });
        assert_eq!(birth(successor).await.unwrap(), ChildBirth::NotForked, "a loss successor is no fork");
        assert_eq!(birth(stranger).await.unwrap(), ChildBirth::NotForked, "a database the parent does not list");
        assert_eq!(birth(Uuid::from_u128(7)).await.unwrap(), ChildBirth::NotForked, "another parent's child");
        assert_eq!(birth(unrecorded).await.unwrap(), ChildBirth::Unrecorded, "listed, with no manifest of its own here");
    }

    #[tokio::test]
    async fn a_loss_successor_retains_exactly_the_source_cut_it_inherited() {
        let store = rtdb_unit_store::memory::units();
        let [lost, successor] = [1, 2].map(Uuid::from_u128);
        record_loss(&store, lost, successor, 7, None, BornOn::default()).await.unwrap();
        record_loss(&store, lost, successor, 7, None, BornOn::default()).await.unwrap();
        let refused = record_loss(&store, lost, successor, 8, None, BornOn::default()).await.unwrap_err();
        assert_eq!(refused.code, crate::errors::FORK_PARENT_CONFLICT);
        let birth = lineage(&store, successor).await.unwrap().born_of.unwrap();
        assert_eq!((birth.database, birth.birth, birth.source_through), (lost, Birth::DeclaredLoss, 7));
        assert_eq!(loss_links(&store, [lost]).await.unwrap(), BTreeSet::from([(lost, successor)]));
    }

    #[tokio::test]
    async fn a_fork_of_a_lost_database_reads_the_erases_of_every_later_successor() {
        let store = rtdb_unit_store::memory::units();
        let [lost, again, last, fork] = [1, 2, 3, 4].map(Uuid::from_u128);
        crate::lineage_secrets::write_birth(&store, lost, lost).await.unwrap();
        record_loss(&store, lost, again, 7, None, BornOn::default()).await.unwrap();
        record_loss(&store, again, last, 7, None, BornOn::default()).await.unwrap();
        assert!(!read_beside_loss(&store, last).await.unwrap(), "each predecessor has only its successor");
        assert!(!read_beside_loss(&store, lost).await.unwrap(), "no loss bore it");
        record_child(&store, lost, fork, Birth::Fork { at: 5, as_of: None }, None, BornOn::default()).await.unwrap();
        assert!(read_beside_loss(&store, again).await.unwrap());
        assert!(read_beside_loss(&store, last).await.unwrap());
        assert!(!read_beside_loss(&store, fork).await.unwrap());
        forget_child(&store, lost, fork).await.unwrap();
        assert!(!read_beside_loss(&store, last).await.unwrap());
        open_birth_edge(&store, lost, again, 0, Uuid::from_u128(1), i64::MAX, None).await.unwrap();
        assert!(!read_beside_loss(&store, last).await.unwrap(), "the successor's own edge");
        open_birth_edge(&store, lost, fork, 0, Uuid::from_u128(1), i64::MAX, None).await.unwrap();
        assert!(read_beside_loss(&store, last).await.unwrap(), "a fork whose birth is not settled");
    }

    #[tokio::test]
    async fn an_ancestry_shares_each_line_only_through_the_least_cut_it_crossed() {
        let store = rtdb_unit_store::memory::units();
        let [founder, early, late, nested, sibling, successor] = [1, 2, 3, 4, 5, 6].map(Uuid::from_u128);
        crate::lineage_secrets::write_birth(&store, founder, founder).await.unwrap();
        let fork = |at| Birth::Fork { at, as_of: None };
        record_child(&store, founder, early, fork(5), None, BornOn::default()).await.unwrap();
        record_child(&store, founder, late, fork(9), None, BornOn::default()).await.unwrap();
        record_child(&store, early, nested, fork(12), None, BornOn::default()).await.unwrap();
        record_child(&store, early, sibling, fork(5), None, BornOn::default()).await.unwrap();
        record_loss(&store, nested, successor, 12, None, BornOn::default()).await.unwrap();

        for (database, expected) in [
            (founder, vec![]),
            (early, vec![(founder, 5)]),
            (late, vec![(founder, 9)]),
            (nested, vec![(early, 12), (founder, 5)]),
            (sibling, vec![(early, 5), (founder, 5)]),
            (successor, vec![(nested, 12), (early, 12), (founder, 5)]),
        ] {
            let mut ancestry = Ancestry::of(&store, database);
            let (mut crossed, mut child) = (Vec::new(), database);
            while let Some(inherited) = ancestry.parent().await.unwrap() {
                assert_eq!(inherited.child, child);
                child = inherited.birth.database;
                crossed.push((child, inherited.through));
            }
            assert_eq!(crossed, expected, "{database}");
        }
    }

    /// Unrun. The fork in the middle lost its register, and a later fork of it wrote one again without the birth. Whoever walks up from
    /// below must not take it for the founder.
    #[tokio::test]
    async fn an_ancestry_does_not_end_at_a_register_that_was_lost() {
        let store = rtdb_unit_store::memory::units();
        let [founder, middle, leaf, later] = [1, 2, 3, 4].map(Uuid::from_u128);
        for (database, bore) in [(founder, founder), (middle, founder), (leaf, middle)] {
            crate::lineage_secrets::write_birth(&store, database, bore).await.unwrap();
        }
        record_child(&store, founder, middle, FORK, None, BornOn::default()).await.unwrap();
        record_child(&store, middle, leaf, FORK, None, BornOn::default()).await.unwrap();
        assert_eq!(with_ancestors(&store, leaf).await.unwrap(), [leaf, middle, founder]);
        lose_register(&store, middle).await;
        record_child(&store, middle, later, FORK, None, BornOn::default()).await.unwrap();
        for database in [leaf, later, middle] {
            assert_eq!(with_ancestors(&store, database).await.unwrap_err().code, crate::errors::LINEAGE_MANIFEST, "{database}");
        }
    }

    #[tokio::test]
    async fn an_ancestry_refuses_a_parent_cycle() {
        let store = rtdb_unit_store::memory::units();
        let [first, second] = [1, 2].map(Uuid::from_u128);
        record_child(&store, first, second, FORK, None, BornOn::default()).await.unwrap();
        record_child(&store, second, first, FORK, None, BornOn::default()).await.unwrap();
        let mut ancestry = Ancestry::of(&store, first);
        assert_eq!(ancestry.parent().await.unwrap().unwrap().birth.database, second);
        assert_eq!(ancestry.parent().await.unwrap_err().code, crate::errors::LINEAGE_CYCLE);
    }

    /// A chain cut short would serve the rows that a database beyond the cut erased.
    #[tokio::test]
    async fn a_chain_with_a_lost_register_is_refused_and_one_with_a_lost_listing_is_whole() {
        let [parent, lost, successor, fork] = [1, 2, 3, 4].map(Uuid::from_u128);
        let born = || async {
            let store = rtdb_unit_store::memory::units();
            for (database, bore) in [(parent, parent), (lost, parent), (successor, lost), (fork, lost)] {
                crate::lineage_secrets::write_birth(&store, database, bore).await.unwrap();
            }
            record_child(&store, parent, lost, FORK, None, BornOn::default()).await.unwrap();
            record_child(&store, lost, fork, FORK, None, BornOn::default()).await.unwrap();
            record_loss(&store, lost, successor, 7, None, BornOn::default()).await.unwrap();
            store
        };
        let forget = async |store: &UnitStore, key: ObjectKey| rtdb_unit_store::passthrough::delete_missing_ok(store, &key).await.unwrap();
        let store = born().await;
        assert_eq!(chain_of(&store, fork, Descent::folded(vec![lost, parent], None)).await.unwrap(), [fork, lost, successor, parent]);
        assert_eq!(chain_of(&store, parent, Descent::folded(Vec::new(), None)).await.unwrap(), [parent]);
        assert_eq!(chain_of(&store, Uuid::from_u128(9), Descent::folded(Vec::new(), None)).await.unwrap(), [Uuid::from_u128(9)], "a founder has no register");

        for (register, database, ancestors) in [
            (lost, fork, vec![lost, parent]), (fork, fork, vec![lost, parent]), (successor, fork, vec![lost, parent]),
            (lost, successor, Vec::new()),
        ] {
            let store = born().await;
            forget(&store, manifest(register).key().unwrap()).await;
            assert_eq!(chain_of(&store, database, Descent::folded(ancestors, None)).await.unwrap_err().code, crate::errors::LINEAGE_MANIFEST, "{register}");
        }

        // A later fork writes the register of the successor again, without its birth. Then nothing but the birth record tells
        // that the erases of the lost database reach that fork too. The same holds one loss further.
        let later = Uuid::from_u128(5);
        for (above, below) in [(successor, vec![successor]), (successor, vec![successor, parent]), (lost, vec![successor])] {
            let store = born().await;
            forget(&store, manifest(above).key().unwrap()).await;
            record_child(&store, above, later, FORK, None, BornOn::default()).await.unwrap();
            assert!(exists(&store, above).await.unwrap());
            let descent = Descent::folded(below, None);
            let database = if above == successor { later } else { Uuid::from_u128(9) };
            if above == lost { record_child(&store, successor, database, FORK, None, BornOn::default()).await.unwrap(); }
            assert_eq!(chain_of(&store, database, descent).await.unwrap_err().code, crate::errors::LINEAGE_MANIFEST, "{above}");
        }
        let store = born().await;
        crate::lineage_secrets::forget_birth(&store, parent).await.unwrap();
        assert_eq!(chain_of(&store, fork, Descent::folded(vec![lost, parent], None)).await.unwrap_err().code,
            crate::errors::LINEAGE_MANIFEST, "nothing says that the last ancestor founded the family");

        let store = born().await;
        for index in [LOSSES, CHILDREN] { forget(&store, child_entry(lost, index, successor).unwrap().key().clone()).await; }
        assert_eq!(chain_of(&store, successor, Descent::folded(vec![parent], Some(lost))).await.unwrap(), [successor, lost, parent]);
    }

    /// The successor of an empty database has no ancestor in its fold, so only its register or its fold's word that it
    /// succeeds a loss shows that the erases of the lost database are its own.
    #[tokio::test]
    async fn a_successor_without_ancestors_whose_register_was_lost_is_refused_and_a_replacement_is_not() {
        use crate::lineage_secrets::{inherit_birth, write_birth};
        use rtdb_keys::family_head::recovery::replaced::{ReplacedRegion, ReplacedRegions};

        let [lost, successor, fork, replacement, abroad] = [1, 2, 3, 4, 5].map(Uuid::from_u128);
        let store = rtdb_unit_store::memory::units();
        write_birth(&store, lost, lost).await.unwrap();
        write_birth(&store, successor, lost).await.unwrap();
        record_loss(&store, lost, successor, 0, None, BornOn::default()).await.unwrap();
        let succeeding = || Descent::folded(Vec::new(), Some(lost));
        assert_eq!(chain_of(&store, successor, succeeding()).await.unwrap(), [successor, lost]);
        assert_eq!(recorded_links(&store, [successor]).await.unwrap(), LossLinks::from([(lost, successor)]));

        rtdb_unit_store::passthrough::delete_missing_ok(&store, &manifest(successor).key().unwrap()).await.unwrap();
        let refused = async |store: &UnitStore| {
            assert_eq!(chain_of(store, successor, succeeding()).await.unwrap_err().code, crate::errors::LINEAGE_MANIFEST);
            assert_eq!(chain_of(store, successor, Descent::unfolded(Vec::new())).await.unwrap_err().code, crate::errors::LINEAGE_MANIFEST);
            assert_eq!(recorded_links(store, [successor]).await.unwrap_err().code, crate::errors::LINEAGE_MANIFEST);
            assert_eq!(require_recorded(store, successor).await.unwrap_err().code, crate::errors::LINEAGE_MANIFEST);
        };
        refused(&store).await;
        record_child(&store, successor, fork, FORK, None, BornOn::default()).await.unwrap();
        assert!(exists(&store, successor).await.unwrap(), "a later child writes the register again, without the birth");
        refused(&store).await;

        let region = ReplacedRegion::new("east-cell", Uuid::from_u128(0xe1), "east", Timestamp(17), Timestamp(17)).unwrap();
        let region = ReplacedRegions::default().followed_by(region).unwrap();
        inherit_birth(&store, replacement, abroad, &region).await.unwrap();
        let replacing = Descent::folded(Vec::new(), Some(Uuid::from_u128(6)));
        assert_eq!(chain_of(&store, replacement, replacing).await.unwrap(), [replacement], "its loss was declared in another Cell");
        for founder in [lost, replacement, Uuid::from_u128(9)] { require_recorded(&store, founder).await.unwrap(); }
        for led_to in [false, true] {
            assert_eq!(recorded_parent(&store, Uuid::from_u128(9), led_to).await.is_err(), led_to,
                "a database that another one leads to is a founder only if its birth record says so");
        }
    }

    #[tokio::test]
    async fn a_database_continues_only_the_lost_ones_before_it() {
        let store = rtdb_unit_store::memory::units();
        let [original, branch, next, last, copy] = [1, 2, 3, 4, 5].map(Uuid::from_u128);
        crate::lineage_secrets::write_birth(&store, original, original).await.unwrap();
        for fork in [branch, copy] {
            record_child(&store, original, fork, Birth::Fork { at: 7, as_of: None }, None, BornOn::default()).await.unwrap();
        }
        for (lost, successor) in [(branch, next), (next, last)] { record_loss(&store, lost, successor, 9, None, BornOn::default()).await.unwrap(); }
        for listed in [last, next, branch] { assert!(continues(&store, last, listed).await.unwrap()); }
        for (database, listed) in [(last, original), (last, copy), (copy, branch), (branch, last), (original, branch)] {
            assert!(!continues(&store, database, listed).await.unwrap(), "{database} does not continue {listed}");
        }
    }

    #[tokio::test]
    async fn a_successor_reaches_every_loss_above_the_root_it_was_born_on() {
        let store = rtdb_unit_store::memory::units();
        let [parent, lost, again, last, stranger] = [1, 2, 3, 4, 5].map(Uuid::from_u128);
        record_child(&store, parent, lost, FORK, None, BornOn::default()).await.unwrap();
        record_child(&store, parent, stranger, FORK, None, BornOn::default()).await.unwrap();
        record_loss(&store, lost, again, 7, None, BornOn::default()).await.unwrap();
        record_loss(&store, again, last, 7, None, BornOn::default()).await.unwrap();

        let links = LossLinks::from([(lost, again), (again, last)]);
        assert_eq!(loss_links(&store, [last, parent]).await.unwrap(), links, "the birth root names only the fork parent");
        assert_eq!(through_losses(last, vec![parent], &links), [again, lost, parent]);
        assert!(loss_links(&store, [stranger, parent]).await.unwrap().is_empty(), "a sibling fork crosses no loss");

        assert_eq!(birth_path(&store, last, parent, 7).await.unwrap(), BirthPath { losses: vec![again, lost], terminal: FORK });
        assert_eq!(birth_path(&store, last, lost, 7).await.unwrap(), BirthPath { losses: vec![again], terminal: Birth::DeclaredLoss });
        assert_eq!(birth_path(&store, lost, parent, 7).await.unwrap(), BirthPath { losses: vec![], terminal: FORK });
        assert!(birth_path(&store, last, stranger, 7).await.is_err());
        assert!(birth_path(&store, last, parent, 8).await.is_err());
        assert!(birth_path(&store, parent, stranger, 7).await.is_err());
        let shifted = Uuid::from_u128(6);
        record_loss(&store, last, shifted, 8, None, BornOn::default()).await.unwrap();
        assert!(birth_path(&store, shifted, parent, 8).await.is_err());
    }
}
