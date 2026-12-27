//! Passive family directory. A caller holds one exclusive turn through a decision and
//! publishes the heads it changed together. Intake cursors retain an epoch, not a roster.

use std::{collections::{BTreeMap, BTreeSet, VecDeque}, ops::Bound::{Excluded, Included}, time::Duration};

use bincode::Options;
use rtdb_index::read_token::TokenPayload;
use rtdb_read_token::TokenSealer;
use sha2::{Digest as _, Sha256};
use rtdb_typed::{
    erase::{binding::{MemberSubjectPosition, SubjectGrant, SubjectHit, SubjectPage}, member_reply::{Next, Reply, completes, routed, rows_left}},
    filter::Predicate,
    query::effective_limit,
};
use {rtdb_value::{codec::{CanonicalCodec, image}, error::{Anomaly, IncorrectKind, Kind}, order_time::OrderTime, timestamp::Timestamp}, rtdb_domain::scope::ScopeFilter};

use std::sync::{Arc, Mutex, Weak};
use super::{ForkShare, LocalClock, MemoryDatabase, retention_step};
use transition::{FamilyCut, ForkClosure, Retirement, StoredRetirement};
use super::family_step::{self, HeadEdit, Resume, ScanStep, TerminalHold};
use stored::CursorHeader;
use family_w30_step::{Shape, Standing};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stored;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod family_w30_step;

pub(crate) mod image;

pub mod transition;
pub mod register;
pub mod transaction;

type Id = [u8; 16];
type Heads = VecDeque<(u64, u64)>;
/// Only a continuation rebinds outstanding duties. A full branch is a
/// data copy, even when its rows are indistinguishable from a continuation.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ForkKind {
    Continue,
    WholeBranch,
    Filtered([u8; 32]),
}

type StoredFork = (bool, Option<[u8; 32]>, Option<[u8; 32]>, i64, Option<Timestamp>);
type StoredOrigin<Fork> = (Option<[u8; 32]>, Option<(Id, u64, Option<Timestamp>, Option<Fork>)>);
type StoredMember = (Id, Id, u64, Vec<Id>, Heads, StoredOrigin<StoredFork>);
type Snapshot = (u64, Vec<(Id, StoredRetirement)>, Vec<StoredMember>, WriterMode);

/// A live WAL owns one independent root. Even shared views cannot attach
/// another member to that root, since the WAL has no family journal.
#[derive(Clone, Default)]
enum Binding {
    #[default]
    Free,
    Independent(std::sync::Arc<()>),
    Directory(std::sync::Arc<()>),
}

/// An engine keeps its original writer discipline even if its directory
/// goes away. A fresh lease for the same discipline may then be acquired.
#[derive(Clone)]
struct Membership {
    image: WriterImage,
    lease: Weak<()>,
    // Freshly minted on bind and every register change. Only the live
    // opening holds this strong reference, never its detached images.
    version: Option<Arc<()>>,
    // A weak loan can follow the private WAL register candidate, but
    // expires at callback exit, including when the callback unwinds.
    control: Weak<()>,
}

/// Only the directory can advance this identity. A detached snapshot takes
/// the current identity by value so publishing its sibling makes it stale.
/// No serialized or caller-supplied sequence can confer this authority.
#[derive(Default)]
pub(crate) struct Publication {
    binding: Mutex<Binding>,
    // Advancing a directory generation and replacing a WAL root preserve
    // this lease. An ordinary detached copy must acquire its own lease.
    member: Mutex<Option<Membership>>,
}

impl Clone for Publication {
    fn clone(&self) -> Self {
        Self {
            binding: Mutex::new(self.binding.lock().expect("publication identity").clone()),
            member: Mutex::new(self.member.lock().expect("membership identity").clone()),
        }
    }
}

impl Publication {
    /// The mode survives a copy or opening. The live directory's lease
    /// and publication generation are never serialized.
    pub(crate) fn writer_mode(&self) -> Option<WriterMode> {
        self.writer_image().map(WriterImage::mode)
    }

    pub(crate) fn writer_image(&self) -> Option<WriterImage> {
        self.member.lock().expect("membership identity").as_ref().map(|member| member.image)
    }

    pub(crate) fn from_image(mode: Option<WriterImage>) -> Self {
        let member = mode.map(|image| Membership { image, lease: Weak::new(), version: None, control: Weak::new() });
        Self { member: Mutex::new(member), ..Self::default() }
    }

    /// Attaching a WAL changes which turn may publish, never who may write.
    pub(crate) fn attach_journal(&mut self, turn: Arc<()>) {
        *self.binding.get_mut().expect("publication identity") = Binding::Independent(turn);
    }

    pub(crate) fn belongs_to(&self, turn: &std::sync::Arc<()>) -> bool {
        matches!(&*self.binding.lock().expect("publication identity"), Binding::Independent(id) if std::sync::Arc::ptr_eq(id, turn))
    }

    pub(super) fn is_journaled(&self) -> bool {
        matches!(&*self.binding.lock().expect("publication identity"), Binding::Independent(_))
    }

    pub(super) fn may_link(&self) -> bool { !self.is_journaled() }

    pub(super) fn detached(&self) -> Self {
        let binding = match &*self.binding.lock().expect("publication identity") {
            Binding::Independent(_) | Binding::Free => Binding::Free,
            Binding::Directory(generation) => Binding::Directory(generation.clone()),
        };
        Self { binding: Mutex::new(binding), ..Self::from_image(self.writer_image()) }
    }

    pub(crate) fn membership(&self) -> Weak<()> {
        self.member.lock().expect("membership identity").as_ref()
            .map(|current| current.lease.clone()).unwrap_or_default()
    }

    pub(crate) fn require_control(&self) -> Result<(), Anomaly> {
        let member = self.member.lock().expect("membership identity");
        if member.as_ref().is_some_and(|m| m.image.mode() == WriterMode::Registered && m.control.upgrade().is_none()) {
            return Err(invalid("A registered control requires the current writer"));
        }
        Ok(())
    }

    pub(crate) fn lend_control(&self, candidate: &mut Self) {
        let member = self.member.lock().expect("membership identity");
        if let (Some(from), Some(to)) = (member.as_ref(), candidate.member.get_mut().expect("membership identity").as_mut()) {
            to.control = from.control.clone();
        }
    }

    pub(super) fn require_standalone(&self) -> Result<(), Anomaly> {
        if self.writer_mode() == Some(WriterMode::Registered) {
            return Err(invalid("The database requires its registered writer"));
        }
        Ok(())
    }

    pub(crate) fn matches(&self, generation: Option<&std::sync::Arc<()>>) -> bool {
        match (&*self.binding.lock().expect("publication identity"), generation) {
            (Binding::Free, None) => true,
            (Binding::Directory(current), Some(expected)) => std::sync::Arc::ptr_eq(current, expected),
            _ => false,
        }
    }

    pub(crate) fn install(&self, generation: &std::sync::Arc<()>) {
        *self.binding.lock().expect("publication identity") = Binding::Directory(generation.clone());
    }
}

pub use rtdb_typed::suspension::WriterMode;
pub(crate) use rtdb_typed::suspension::WriterImage;

mod sealed {
    pub trait Writers {}
}

pub trait FamilyWriters: sealed::Writers + Clone + Default {
    const MODE: WriterMode;
}

#[derive(Clone, Default)]
pub struct Standalone;
impl sealed::Writers for Standalone {}
impl FamilyWriters for Standalone {
    const MODE: WriterMode = WriterMode::Standalone;
}

#[derive(Clone, Default)]
pub struct Registered;
impl sealed::Writers for Registered {}
impl FamilyWriters for Registered {
    const MODE: WriterMode = WriterMode::Registered;
}

/// Standalone directories have no suspension registers.
pub type Families = FamilySet<Standalone>;
/// Managed directories require a live register for new forks, restores,
/// published drops and terminal routing. Recovery and settlement of an
/// existing reservation keep their own evidence.
/// Even *two* standalone writers cannot authorize a managed succession.
///
/// ```compile_fail
/// use rtdb_typed_memory::memory::{MemoryDatabase, family::{ManagedFamilies, transition::TerminalRetention}};
/// fn wrong_authority(directory: &mut ManagedFamilies, parent: &MemoryDatabase, child: &MemoryDatabase) {
///     directory.seal_successor(
///         parent.standalone_writer(), parent.family_cut(), child.standalone_writer(), TerminalRetention::NONE,
///     ).unwrap();
/// }
/// ```
pub type ManagedFamilies = FamilySet<Registered>;

#[derive(Clone, Default)]
pub struct FamilySet<A: FamilyWriters> {
    writers: std::marker::PhantomData<A>,
    pub(crate) publication: Publication,
    epoch: u64,
    members: BTreeMap<Id, Member>,
    // Derived from the pending births. No second durable timer owner.
    reservations: BTreeSet<(i64, Id)>,
    // Rebuilt from live births and retired orders. A key cannot reserve a second child.
    orders: BTreeMap<[u8; 32], Id>,
    logical_cursor: Option<(i64, Id)>,
    roots: BTreeMap<Id, BTreeMap<u64, Id>>,
    // Every retired identity is permanently fenced. Only a born member
    // names a lineage and consumes a birth epoch and a root revision.
    retired: BTreeMap<Id, Retirement>,
    revisions: BTreeMap<Id, u64>,
}

/// Directory visibility is independent of family membership and history leases.
/// A retained restore copy has no Fork order and needs no Attach.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum MemberRoute {
    Direct = 0,
    Reserved = 1,
    Attached = 2,
}

impl MemberRoute {
    pub fn published(self) -> bool {
        family_w30_step::shown(self.standing())
    }

    fn standing(self) -> Standing {
        match self {
            Self::Direct => Standing::Direct,
            Self::Reserved => Standing::Reserved,
            Self::Attached => Standing::Attached,
        }
    }
}

/// A lifecycle key carries an unsigned wire stamp in the signed millisecond
/// range of the local store. Invalid keys cannot become unkeyed reservations.
fn fork_issue(key: &[u8; 32]) -> Option<u64> {
    let (issued, _) = rtdb_domain::retry_identity::lifecycle_parts(key)?;
    i64::try_from(issued).ok()?;
    Some(issued)
}

/// A preparation has a fixed timer even when the embedding installation
/// has no network retry keys. A retry or reopening cannot re-arm it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Preparation {
    pub key: Option<[u8; 32]>,
    pub began_millis: i64,
}

impl Preparation {
    pub fn keyed(key: [u8; 32], began_millis: i64) -> Self {
        Self { key: Some(key), began_millis }
    }

    fn logical(parent: &MemoryDatabase) -> Self {
        Self { key: None, began_millis: parent.state.time.map_or(0, |t| t.0.div_euclid(1_000)) }
    }

    /// The local clock stores whole milliseconds. A keyed preparation must
    /// start before the expiry of the admission key.
    pub fn valid(self) -> bool {
        use rtdb_domain::lapse::{ForkWindow, WitnessedLower};
        let began = self.began_millis;
        if !family_w30_step::began_in_range(began) { return false; }
        let Some(key) = self.key else { return true; };
        let at = WitnessedLower::from_persisted_widened(Timestamp(began.saturating_mul(1_000)));
        fork_issue(&key).is_some_and(|issued|
            !ForkWindow::pending(issued, None).expired(Some(at)))
    }

    pub fn deadline(self) -> Timestamp {
        Timestamp(rtdb_domain::birth::reservation_end(self.began_millis).saturating_mul(1_000))
    }

    fn allows_attach(self, lower: rtdb_domain::lapse::WitnessedLower) -> bool {
        use rtdb_domain::lapse::{AttachWindow, ForkWindow};
        match self.key {
            Some(key) => fork_issue(&key).is_some_and(|issued|
                ForkWindow::attachment(issued, self.began_millis, lower) == AttachWindow::Open),
            None => family_w30_step::unkeyed_attach(
                lower.as_micros().div_euclid(1_000), self.began_millis, rtdb_domain::lapse::lapsed(self.deadline(), Some(lower)),
            ),
        }
    }
}

/// A live fork retains its preparation after the timer is cancelled.
/// Attachment permanently binds the lower bound that admitted it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct ForkAdmission {
    pub preparation: Preparation,
    pub attached_at: Option<Timestamp>,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ForkWindowRefusal {
    KeyConflict,
    Occupied,
    Spent,
}

impl<A: FamilyWriters> FamilySet<A> {
    /// Resolve a keyed order under the same borrow as its birth or close.
    /// A caller must first match the host-specific terms of the order.
    pub fn fork_window(&self, id: Id, key: [u8; 32]) -> Result<rtdb_domain::lapse::ForkWindow, ForkWindowRefusal> {
        use rtdb_domain::lapse::ForkWindow;
        if self.fork_key_conflicts(id, key) { return Err(ForkWindowRefusal::KeyConflict); }
        if self.retired.contains_key(&id) { return Err(ForkWindowRefusal::Spent); }
        if let Some(admission) = self.fork_admission(id) {
            if admission.preparation.key != Some(key) { return Err(ForkWindowRefusal::Occupied); }
            return Ok(match admission.attached_at {
                Some(_) => ForkWindow::Attached,
                None => ForkWindow::Prepared { began_millis: admission.preparation.began_millis },
            });
        }
        if !self.fresh(id) { return Err(ForkWindowRefusal::Occupied); }
        let issued_millis = fork_issue(&key).ok_or(ForkWindowRefusal::KeyConflict)?;
        Ok(ForkWindow::Unseen { issued_millis })
    }

    /// The number of distinct keyed orders, including retired ones.
    /// Hosts check this and each binding when reopening their own receipts.
    pub fn fork_order_count(&self) -> usize { self.orders.len() }

    pub fn fork_admission(&self, id: Id) -> Option<ForkAdmission> {
        match self.members.get(&id)?.origin {
            Origin::Fork { admission, .. } => Some(admission),
            Origin::Root { .. } | Origin::Kept(_) => None,
        }
    }

    pub fn preparation(&self, id: Id) -> Option<Preparation> {
        let admission = self.fork_admission(id)?;
        admission.attached_at.is_none().then_some(admission.preparation)
    }

    /// The retry key of a dropped attachment remains spent after the last
    /// descendant and all payloads have been reclaimed.
    pub fn holds_fork_order(&self, id: Id, key: [u8; 32]) -> bool {
        self.orders.get(&key) == Some(&id)
    }

    fn fork_key_conflicts(&self, id: Id, key: [u8; 32]) -> bool {
        transition::key_conflict(self.orders.get(&key).copied().map(u128::from_be_bytes), u128::from_be_bytes(id))
    }

    /// Bound a logical-clock sweep to one visit per pending birth at entry.
    pub fn reservation_count(&self) -> usize {
        self.reservations.len()
    }

    /// Schedule the first pending birth. A wake is a hint, never a clock witness.
    pub fn next_reservation(&self) -> Option<Timestamp> {
        self.reservations.first().map(|&(deadline, _)| Timestamp(deadline))
    }

    /// One bounded visit under the caller's exclusive turn. On a shared
    /// external clock only the earliest deadline matters. Logical histories
    /// have independent clocks, so rotate, even past a stationary parent.
    pub fn due_reservation(
        &mut self, clock: LocalClock, ordered: impl FnOnce(Id, Id) -> Option<Timestamp>,
    ) -> Option<(Id, Preparation, rtdb_domain::lapse::WitnessedLower)> {
        let (deadline, id) = self.visited_reservation(clock)?;
        let lower = match clock {
            LocalClock::External(lower) => lower,
            LocalClock::Logical => clock.witness(ordered(self.fork_source(id)?.database, id))?,
        };
        if !rtdb_domain::lapse::lapsed(Timestamp(deadline), Some(lower)) { return None; }
        Some((id, self.preparation(id)?, lower))
    }

    fn visited_reservation(&mut self, clock: LocalClock) -> Option<(i64, Id)> {
        let first = *self.reservations.first()?;
        if matches!(clock, LocalClock::External(_)) { return Some(first); }
        let next = self.logical_cursor.and_then(|cursor|
            self.reservations.range((Excluded(cursor), std::ops::Bound::Unbounded)).next().copied())
            .unwrap_or(first);
        self.logical_cursor = Some(next);
        Some(next)
    }
}

/// The immutable facts a host can still cite on replay after retirement.
/// A retired member carries no token key, selection or pending reservation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Birth {
    Root { feed_key: Option<[u8; 32]> },
    Kept(FamilyCut),
    Fork { source: FamilyCut, feed_key: Option<[u8; 32]> },
}

impl Birth {
    fn parent_cut(self) -> Option<FamilyCut> {
        match self {
            Self::Root { .. } => None,
            Self::Kept(source) | Self::Fork { source, .. } => Some(source),
        }
    }

    fn stored(self) -> StoredOrigin<()> {
        match self {
            Self::Root { feed_key } => (feed_key, None),
            Self::Kept(source) => (None, Some((source.database, source.position, source.time, None))),
            Self::Fork { source, feed_key } => (feed_key, Some((source.database, source.position, source.time, Some(())))),
        }
    }

    fn reopen(id: Id, root: Id, (feed_key, parent): StoredOrigin<()>) -> Option<Self> {
        let Some((database, position, time, fork)) = parent else {
            return (root == id).then_some(Self::Root { feed_key });
        };
        if !family_w30_step::has_parent(root == id, database == id, position, time.is_some()) { return None; }
        let source = FamilyCut { database, position, time };
        match fork {
            Some(()) => Some(Self::Fork { source, feed_key }),
            None => feed_key.is_none().then_some(Self::Kept(source)),
        }
    }
}

/// A direct member (root or retained restore copy) has no fork order.
/// The selection itself never enters the directory. Attachment changes
/// visibility only, and retirement drops the filter commitment.
#[derive(Clone, Copy)]
enum Origin {
    Root { feed_key: Option<[u8; 32]> },
    Kept(FamilyCut),
    Fork { source: FamilyCut, kind: ForkKind, admission: ForkAdmission, feed_key: Option<[u8; 32]> },
}

impl Origin {
    fn route(self) -> MemberRoute {
        let attachment = match self {
            Self::Root { .. } | Self::Kept(_) => None,
            Self::Fork { admission, .. } => Some(admission.attached_at.is_some()),
        };
        match family_w30_step::standing(attachment) {
            Standing::Direct => MemberRoute::Direct,
            Standing::Reserved => MemberRoute::Reserved,
            Standing::Attached => MemberRoute::Attached,
        }
    }

    fn birth(self) -> Birth {
        match self {
            Self::Root { feed_key } => Birth::Root { feed_key },
            Self::Kept(source) => Birth::Kept(source),
            Self::Fork { source, feed_key, .. } => Birth::Fork { source, feed_key },
        }
    }

    fn parent_cut(self) -> Option<FamilyCut> { self.birth().parent_cut() }

    fn feed_key(self) -> Option<[u8; 32]> {
        match self {
            Self::Root { feed_key } | Self::Fork { feed_key, .. } => feed_key,
            Self::Kept(_) => None,
        }
    }

    fn stored(self) -> StoredOrigin<StoredFork> {
        let fork = match self {
            Self::Root { .. } | Self::Kept(_) => None,
            Self::Fork { kind, admission, .. } => {
                let (continues, selection) = match kind {
                    ForkKind::Continue => (true, None),
                    ForkKind::WholeBranch => (false, None),
                    ForkKind::Filtered(digest) => (false, Some(digest)),
                };
                Some((continues, selection, admission.preparation.key, admission.preparation.began_millis, admission.attached_at))
            }
        };
        (self.feed_key(), self.parent_cut().map(|source| (source.database, source.position, source.time, fork)))
    }
}

/// The directory owns one exclusive live membership. A weak backlink
/// in the engine cannot keep a closed directory alive or transfer its
/// authority to the same database id in another directory.
enum Authority {
    Unbound,
    Bound(Arc<()>),
}

impl Authority {
    fn bind(db: &MemoryDatabase, writers: WriterMode) -> Result<Self, Anomaly> {
        db.require_live()?;
        let mut current = db.publication.member.lock().expect("membership identity");
        if let Some(prior) = current.as_ref() {
            if prior.image.mode() != writers { return Err(invalid("Changed family writer authority")); }
            if prior.lease.upgrade().is_some() { return Err(invalid("The database already belongs to a family")); }
        }
        let lease = Arc::new(());
        let image = current.as_ref().map(|old| old.image).unwrap_or(match writers {
            WriterMode::Standalone => WriterImage::Standalone,
            WriterMode::Registered => WriterImage::first_epoch(),
        });
        *current = Some(Membership { image, lease: Arc::downgrade(&lease), version: None, control: Weak::new() });
        Ok(Self::Bound(lease))
    }

    fn holds(&self, db: &MemoryDatabase) -> bool {
        let Self::Bound(lease) = self else { return false };
        db.publication.membership().ptr_eq(&Arc::downgrade(lease))
    }
}

struct Member {
    origin: Origin,
    authority: Authority,
    root: Id,
    born: u64,
    ancestors: BTreeSet<Id>,
    heads: Heads,
}

impl Member {
    /// What the directory keeps of a member that leaves. A keyed fork that no closure ended still spends its order.
    fn retirement(&self, closure: Option<ForkClosure>) -> Retirement {
        match (self.origin, closure) {
            (Origin::Fork { source, kind, feed_key, admission: ForkAdmission { preparation: Preparation { key: Some(key), .. }, .. } }, None) =>
                Retirement::DroppedFork { root: self.root, source, feed_key, key, filtered: matches!(kind, ForkKind::Filtered(_)) },
            _ => Retirement::Member { root: self.root, birth: self.origin.birth(), closure },
        }
    }
}

/// Copying directory metadata cannot authorize operations on the original
/// live engines. Only a paired family copy or authenticated recovery binds it.
impl Clone for Member {
    fn clone(&self) -> Self {
        Self {
            origin: self.origin, authority: Authority::Unbound, root: self.root, born: self.born,
            ancestors: self.ancestors.clone(), heads: self.heads.clone(),
        }
    }
}

/// The histories of one family, whose engines share the erase ledger of `owner` and are each given once.
fn member_histories(
    owner: &MemoryDatabase, group: &[&MemoryDatabase],
) -> Result<BTreeMap<rtdb_value::coord::DatabaseId, Arc<super::purge::MemberHistory>>, Anomaly> {
    let mut histories = BTreeMap::new();
    for db in group {
        let member = db.member.as_ref().ok_or_else(super::snapshot::invalid)?;
        if !Arc::ptr_eq(&db.erasures, &owner.erasures)
            || histories.insert(rtdb_value::coord::DatabaseId(db.id), member.snapshot_clone()).is_some()
        { return Err(super::snapshot::invalid()); }
    }
    Ok(histories)
}

fn invalid(message: &'static str) -> Anomaly {
    Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), message)
}

/// All heads observed through one turn, including those changed by a linked purge
/// and a restore's optional retained copy, get the same intake epoch.
pub struct Turn<'a, A: FamilyWriters> {
    families: &'a mut FamilySet<A>,
    epoch: u64,
    added: bool,
}

impl<A: FamilyWriters> FamilySet<A> {
    #[cfg(any(test, feature = "test-support"))]
    pub fn simulate_remaining_turns(&mut self, remaining: u64) {
        self.epoch = self.epoch.max(u64::MAX - remaining);
    }

    pub fn epoch(&self) -> u64 { self.epoch }

    /// Retiring the last live member cannot free its identity for reuse.
    pub(crate) fn retirements(&self) -> &BTreeMap<Id, Retirement> { &self.retired }

    pub(crate) fn live_birth(&self, id: Id) -> Option<Birth> { Some(self.members.get(&id)?.origin.birth()) }

    pub fn retired_birth(&self, id: Id) -> Option<Birth> { self.retired.get(&id)?.birth() }

    /// An inherited purge can advance the suspended member. Only the exact
    /// head displaced by this decision can have given birth to the copy.
    pub fn matches_restore_source(&self, fence: FamilyCut, source: FamilyCut, copy: Option<Id>) -> bool {
        family_w30_step::displaces(
            source.database == fence.database, source == fence, source.position > fence.position, source.time > fence.time,
        ) && copy.is_none_or(|id| {
                self.live_birth(id).or_else(|| self.retired_birth(id)) == Some(Birth::Kept(source))
            })
    }

    pub fn len(&self) -> usize { self.members.len() }

    pub fn is_empty(&self) -> bool { self.members.is_empty() }

    pub fn root(&self, id: Id) -> Option<Id> { Some(self.members.get(&id)?.root) }

    /// Whether `id` is currently the active root of its family: either the
    /// founder itself (`member.root == id`) or an attached `ForkKind::Continue`
    /// replacement whose predecessors have all retired.
    pub fn is_family_root(&self, id: Id) -> bool {
        let Some(member) = self.members.get(&id) else { return false };
        if member.root == id {
            return true;
        }
        matches!(member.origin, Origin::Fork { kind: ForkKind::Continue, .. })
            && member.origin.route().published()
            && member.ancestors.iter().all(|ancestor| !self.members.contains_key(ancestor))
    }

    pub fn birth(&self, id: Id) -> Option<u64> { Some(self.members.get(&id)?.born) }

    pub fn route(&self, id: Id) -> Option<MemberRoute> { Some(self.members.get(&id)?.origin.route()) }

    /// The exact direct parent of a live fork or kept copy, even after the parent retires.
    pub fn parent_cut(&self, id: Id) -> Option<FamilyCut> { self.members.get(&id)?.origin.parent_cut() }

    /// The immutable feed identity supplied at birth.
    pub fn feed_key(&self, id: Id) -> Option<[u8; 32]> { self.members.get(&id)?.origin.feed_key() }

    pub fn published(&self, id: Id) -> bool { self.route(id).is_some_and(MemberRoute::published) }

    pub fn fresh(&self, id: Id) -> bool {
        family_step::fresh_member(self.members.contains_key(&id), self.retired.contains_key(&id))
    }

    pub fn retired_unborn(&self, id: Id) -> bool { self.retired.get(&id).is_some_and(|entry| entry.root().is_none()) }

    pub fn retired_count(&self) -> usize { self.retired.len() }

    pub fn retired_member(&self, id: Id) -> bool { self.retired_root(id).is_some() }

    /// Check a host's recorded Drop without disclosing any reservation key.
    pub fn retired_by_drop(&self, id: Id) -> bool {
        matches!(self.retired.get(&id), Some(Retirement::Member { closure: None, .. } | Retirement::DroppedFork { .. }))
    }

    fn retired_root(&self, id: Id) -> Option<Id> { self.retired.get(&id)?.root() }

    pub fn descends_from(&self, id: Id, ancestor: Id) -> bool {
        self.members.get(&id).is_some_and(|member| member.ancestors.contains(&ancestor))
    }

    /// Once the direct parent retires, list the child under each ancestor
    /// so a walk of the living family cannot miss the orphaned branch.
    pub fn listed_under(&self, child: Id, parent: Id) -> bool {
        self.parent_cut(child).is_some_and(|source| family_w30_step::listed(
            source.database == parent, self.retired_member(source.database), self.descends_from(child, parent),
        ))
    }

    /// The greatest causal stamp of the current family. Never use it to release
    /// an externally timed right or retire a receipt.
    pub fn ordered_time<'a>(
        &self, id: Id, mut member: impl FnMut(Id) -> Option<&'a MemoryDatabase>,
    ) -> Result<Option<OrderTime>, Anomaly> {
        let missing = || invalid("Missing family member");
        let root = self.root(id).ok_or_else(missing)?;
        let mut maximum = None;
        for &id in self.roots.get(&root).ok_or_else(missing)?.values() {
            let db = member(id).filter(|db| {
                transaction::names_member(u128::from_be_bytes(db.id), u128::from_be_bytes(id))
            }).ok_or_else(missing)?;
            self.check_member(db)?;
            maximum = retention_step::extend_family_order(maximum, db.order_time().map(OrderTime::as_micros));
        }
        Ok(maximum.map(|stamp| OrderTime::of_head(Timestamp(stamp))))
    }

    pub fn head_at(&self, id: Id, intake: u64) -> Option<u64> {
        let member = self.members.get(&id)?;
        let visible = member.heads.partition_point(|(epoch, _)| family_step::visible_turn(*epoch, intake));
        Some(member.heads.get(family_step::last_visible(visible)?)?.1)
    }

    /// Check capacity before any irreversible mutation (including child registration).
    pub fn check_turn(&self) -> Result<(), Anomaly> {
        self.next_turn().map(|_| ())
    }

    fn next_turn(&self) -> Result<u64, Anomaly> {
        family_step::successor(self.epoch).ok_or_else(|| invalid("The family intake sequence is exhausted"))
    }

    /// Reserve the next epoch, publishing it only at a birth or a changed head.
    pub(super) fn begin(&mut self) -> Result<Turn<'_, A>, Anomaly> {
        let epoch = self.next_turn()?;
        Ok(Turn { families: self, epoch, added: false })
    }

    #[cfg(test)]
    pub(super) fn retire(&mut self, id: Id) -> bool { self.retire_as(id, None) }

    /// Remove one member, keeping descendants reachable even if a direct parent retires.
    fn retire_as(&mut self, id: Id, closure: Option<ForkClosure>) -> bool {
        let std::collections::btree_map::Entry::Occupied(slot) = self.members.entry(id) else { return false };
        let revision = self.revisions.entry(slot.get().root).or_default();
        let Some(next) = family_step::next_revision(*revision, self.epoch) else { return false };
        let member = slot.remove();
        *revision = next;
        self.retired.insert(id, member.retirement(closure));
        self.leave_roster(id, &member);
        true
    }

    /// Takes a retired member out of its family, and its timer with it where its attach was still open.
    fn leave_roster(&mut self, id: Id, member: &Member) {
        if let Origin::Fork { admission: ForkAdmission { preparation, attached_at: None }, .. } = member.origin {
            self.reservations.remove(&(preparation.deadline().0, id));
        }
        if let Some(roster) = self.roots.get_mut(&member.root) {
            roster.remove(&member.born);
            if roster.is_empty() { self.roots.remove(&member.root); }
        }
    }

    /// Only a live engine can release its own intake history.
    pub fn trim_member(&mut self, db: &MemoryDatabase) -> Result<(), Anomaly> {
        self.check_member(db)?;
        self.trim(db.id, db.retention.floor)
    }

    fn trim(&mut self, id: Id, floor: u64) -> Result<(), Anomaly> {
        let member = self.members.get_mut(&id).ok_or_else(|| invalid("Unknown family member"))?;
        if member.heads.back().is_none_or(|(_, head)| family_step::retired_head(*head, floor)) {
            return Err(invalid("The family floor exceeds its head"));
        }
        let expired = member.heads.partition_point(|(_, head)| family_step::retired_head(*head, floor));
        member.heads.drain(..expired);
        Ok(())
    }

    /// Copy the live engines of each supplied family as one independent unit.
    /// A snapshot must never turn a linked purge into a local-only operation.
    pub fn fork_members<'a>(
        &self, members: impl IntoIterator<Item = &'a MemoryDatabase>,
    ) -> Result<(Self, BTreeMap<Id, MemoryDatabase>), Anomaly> {
        use rtdb_value::coord::DatabaseId;

        let mut directory = self.clone();
        let mut copies = BTreeMap::new();
        for (root, group) in self.families_of(members)? {
            let owner = group.first().ok_or_else(super::snapshot::invalid)?;
            let mut histories = member_histories(owner, &group)?;
            if !family_w30_step::copies_roster(histories.len(), self.roots.get(&root).map(BTreeMap::len)) {
                return Err(super::snapshot::invalid());
            }
            let detached = owner.erasures.lock().expect("memory erase ledger").detach_family(&histories)?;
            let family = Arc::new(Mutex::new(detached));
            for db in group {
                let history = histories.remove(&DatabaseId(db.id)).ok_or_else(super::snapshot::invalid)?;
                let copy = db.copy_for_family(Some(history), Arc::clone(&family));
                directory.bind(&copy)?;
                copies.insert(db.id, copy);
            }
            image::link_births(&family.lock().expect("detached family ledger"), &mut copies)?;
        }
        Ok((directory, copies))
    }

    /// The live engines to copy, by the root of their family. An engine with a journal of its own has no family copy.
    fn families_of<'a>(
        &self, members: impl IntoIterator<Item = &'a MemoryDatabase>,
    ) -> Result<BTreeMap<Id, Vec<&'a MemoryDatabase>>, Anomaly> {
        let mut groups = BTreeMap::<Id, Vec<&MemoryDatabase>>::new();
        for database in members {
            self.check_member(database)?;
            if database.publication.is_journaled() { return Err(invalid("Copy the independent journal through its own opening")); }
            let root = self.root(database.id).ok_or_else(super::snapshot::invalid)?;
            groups.entry(root).or_default().push(database);
        }
        Ok(groups)
    }

    fn bind(&mut self, db: &MemoryDatabase) -> Result<(), Anomaly> {
        let member = self.members.get_mut(&db.id).ok_or_else(super::snapshot::invalid)?;
        member.authority = Authority::bind(db, A::MODE)?;
        Ok(())
    }

    fn check_owner(&self, db: &MemoryDatabase) -> Result<(), Anomaly> {
        db.require_live()?;
        if !self.members.get(&db.id).is_some_and(|member| member.authority.holds(db)) {
            return Err(invalid("The database belongs to another family opening"));
        }
        Ok(())
    }

    /// Single-image capture, including parents that retired before their descendants.
    pub(crate) fn snapshot(&self) -> Result<Vec<u8>, Anomaly> {
        let retired = self.retired.iter().map(|(&id, &entry)| (id, entry.store())).collect();
        let image: Snapshot = (self.epoch, retired, self.members.iter().map(|(&id, member)| {
            (id, member.root, member.born, member.ancestors.iter().copied().collect(), member.heads.clone(), member.origin.stored())
        }).collect(), A::MODE);
        bincode::serialize(&image).map_err(|_| invalid("Cannot encode family membership"))
    }

    pub(crate) fn reopen(bytes: &[u8]) -> Result<Self, Anomaly> {
        let bad = || invalid("Invalid family membership image");
        let (epoch, retired, members, writers): Snapshot = bincode::DefaultOptions::new().with_fixint_encoding()
            .with_limit(bytes.len() as u64).deserialize(bytes).map_err(|_| bad())?;
        if writers != A::MODE { return Err(invalid("Family writer authority does not match the opening")); }
        let born = retired.iter().filter(|(_, entry)| entry.0.is_some()).count();
        if !family_step::roster_fits(born as u64, members.len() as u64, epoch) { return Err(bad()); }
        let mut index = Self { epoch, ..Self::default() };
        for (id, stored) in retired { index.reopen_retired(id, stored).ok_or_else(bad)?; }
        index.count_revisions().ok_or_else(bad)?;
        let mut births = BTreeSet::new();
        for stored in members {
            let first = births.insert(stored.2);
            index.reopen_member(stored, first).ok_or_else(bad)?;
        }
        if !index.is_whole() { return Err(bad()); }
        Ok(index)
    }

    /// Takes one stored retirement. Its identity and its fork order are each spent once.
    fn reopen_retired(&mut self, id: Id, stored: StoredRetirement) -> Option<()> {
        let entry = Retirement::load(id, stored)?;
        if entry.retry_key().is_some_and(|key| self.orders.insert(key, id).is_some()) { return None; }
        self.retired.insert(id, entry).is_none().then_some(())
    }

    /// `alone` says that no other member was born at the same epoch.
    fn reopen_member(&mut self, (id, root, born, ancestry, heads, origin): StoredMember, alone: bool) -> Option<()> {
        if !family_step::birth_slot(born, self.epoch, alone) || !self.fresh(id) { return None; }
        let ancestors = reopen_ancestors(id, root, &ancestry)?;
        let first = reopen_heads(born, self.epoch, &heads)?;
        let origin = self.reopen_origin(id, root, &ancestors, first, origin)?;
        self.roots.entry(root).or_default().insert(born, id);
        self.members.insert(id, Member { origin, authority: Authority::Unbound, root, born, ancestors, heads });
        Some(())
    }

    /// Each retired member advanced the revision of its root once.
    fn count_revisions(&mut self) -> Option<()> {
        let roots: Vec<Id> = self.retired.values().filter_map(|entry| entry.root()).collect();
        for root in roots {
            if self.retired_unborn(root) { return None; }
            let revision = self.revisions.entry(root).or_default();
            *revision = family_step::next_revision(*revision, self.epoch)?;
        }
        Some(())
    }

    /// `first` is the first head that the member still lists.
    fn reopen_origin(
        &mut self, id: Id, root: Id, ancestors: &BTreeSet<Id>, first: u64, (feed_key, parent): StoredOrigin<StoredFork>,
    ) -> Option<Origin> {
        let Some((database, position, time, fork)) = parent else {
            return (id == root).then_some(Origin::Root { feed_key });
        };
        if !ancestors.contains(&database) || !family_w30_step::cut_is_whole(position, time.is_some()) || first <= position { return None; }
        let source = FamilyCut { database, position, time };
        let Some(fork) = fork else { return feed_key.is_none().then_some(Origin::Kept(source)); };
        let (kind, admission) = self.reopen_fork(id, fork)?;
        Some(Origin::Fork { source, kind, admission, feed_key })
    }

    /// Spends the order of a stored fork again, and arms its timer while its attach is open.
    fn reopen_fork(&mut self, id: Id, (continues, selection, key, began_millis, attached_at): StoredFork) -> Option<(ForkKind, ForkAdmission)> {
        let kind = match (family_w30_step::shape(continues, selection.is_some())?, selection) {
            (Shape::Continue, _) => ForkKind::Continue,
            (Shape::Whole, _) => ForkKind::WholeBranch,
            (Shape::Filtered, selection) => ForkKind::Filtered(selection?),
        };
        let preparation = Preparation { key, began_millis };
        if !preparation.valid() || key.is_some_and(|k| self.orders.insert(k, id).is_some()) { return None; }
        match attached_at {
            Some(at) => preparation.allows_attach(rtdb_domain::lapse::WitnessedLower::from_persisted_widened(at)).then_some(())?,
            None => { self.reservations.insert((preparation.deadline().0, id)); }
        }
        Some((kind, ForkAdmission { preparation, attached_at }))
    }

    fn closed(&self, id: Id) -> bool { self.retired.get(&id).and_then(|prior| prior.closure()).is_some() }

    /// Whether every parent and ancestor that the directory names is one that it can account for.
    fn is_whole(&self) -> bool {
        self.retired.iter().all(|(&id, entry)| self.bore_retired(id, *entry))
            && self.members.values().all(|member| self.accounts_for(member))
    }

    /// Whether the parent that a retired birth names can have borne it.
    fn bore_retired(&self, id: Id, entry: Retirement) -> bool {
        entry.birth().and_then(Birth::parent_cut).is_none_or(|FamilyCut { database: parent, .. }| family_w30_step::bore(
            parent == id, self.root(parent).or_else(|| self.retired_root(parent)) == entry.root(),
            self.route(parent) == Some(MemberRoute::Reserved), self.closed(parent),
        ))
    }

    /// Whether every ancestor of a live member is one that this directory knows, and each live one stands above it.
    fn accounts_for(&self, member: &Member) -> bool {
        member.ancestors.iter().all(|&id| family_w30_step::known_ancestor(
            self.members.contains_key(&id), self.retired_root(id) == Some(member.root), self.closed(id),
        )) && member.ancestors.iter().filter_map(|id| self.members.get(id)).all(|parent| {
            parent.origin.route().published() && family_step::live_ancestor(
                parent.root == member.root, parent.born, member.born, parent.ancestors.is_subset(&member.ancestors),
            )
        })
    }
}

/// The ancestors of a stored member, each listed once.
fn reopen_ancestors(id: Id, root: Id, ancestry: &[Id]) -> Option<BTreeSet<Id>> {
    let ancestors: BTreeSet<_> = ancestry.iter().copied().collect();
    family_step::ancestry_shape(
        ancestors.len(), ancestry.len(), ancestors.contains(&id), id == root, ancestors.contains(&root),
    ).then_some(ancestors)
}

/// The first head of a stored member, whose heads rise from its birth on.
fn reopen_heads(born: u64, epoch: u64, heads: &Heads) -> Option<u64> {
    let &(_, first) = heads.front()?;
    let rises = heads.iter().all(|&(at, _)| family_step::observed_at(born, at, epoch))
        && heads.iter().is_sorted_by(|a, b| family_step::increasing_heads(a.0, a.1, b.0, b.1));
    rises.then_some(first)
}

impl<A: FamilyWriters> Turn<'_, A> {
    #[cfg(test)]
    fn birth(&mut self, id: Id, parent: Option<Id>, head: u64) -> Result<(), Anomaly> {
        let origin = match parent {
            None => Origin::Root { feed_key: None },
            Some(database) => Origin::Kept(FamilyCut { database, position: 0, time: None }),
        };
        self.insert(id, head, origin, Authority::Unbound)
    }

    fn register(&mut self, db: &MemoryDatabase, origin: Origin) -> Result<(), Anomaly> {
        self.insert(db.id, db.head, origin, Authority::bind(db, A::MODE)?)
    }

    fn insert(&mut self, id: Id, head: u64, origin: Origin, authority: Authority) -> Result<(), Anomaly> {
        let born = self.epoch;
        let (root, ancestors) = match origin.parent_cut() {
            None => (id, BTreeSet::new()),
            Some(source) => {
                let parent = source.database;
                let prior = self.families.members.get(&parent).filter(|m| m.origin.route().published()).ok_or_else(|| invalid("Unknown family parent"))?;
                let mut ancestors = prior.ancestors.clone();
                ancestors.insert(parent);
                (prior.root, ancestors)
            }
        };
        self.families.check_child(id)?;
        if !family_step::birth_slot(born, self.epoch, !self.added) {
            return Err(invalid("Repeated birth in a family turn"));
        }
        let roster = self.families.roots.entry(root).or_default();
        self.families.epoch = born;
        self.added = true;
        roster.insert(born, id);
        if let Origin::Fork { admission, .. } = origin {
            let p = admission.preparation;
            if let Some(key) = p.key { self.families.orders.insert(key, id); }
            self.families.reservations.insert((p.deadline().0, id));
        }
        self.families.members.insert(id, Member { origin, authority, root, born, ancestors, heads: VecDeque::from([(born, head)]) });
        Ok(())
    }

    pub(super) fn observe(&mut self, id: Id, head: u64, floor: u64) -> Result<(), Anomaly> {
        let member = self.families.members.get_mut(&id).ok_or_else(|| invalid("Unknown family member"))?;
        let Some(tail) = member.heads.back_mut() else { return Err(invalid("Missing family head")); };
        let epoch = self.epoch;
        match family_step::head_edit(tail.0, tail.1, epoch, head, floor) {
            HeadEdit::Invalid => return Err(invalid("Invalid family head")),
            HeadEdit::Keep => (),
            HeadEdit::Append => {
                member.heads.push_back((epoch, head));
                self.families.epoch = epoch;
            }
            HeadEdit::Replace => *tail = (epoch, head),
        }
        self.families.trim(id, floor)
    }
}

/// A terminal hold uses the host's tier limit. A zero hold grants no right to fork.
pub fn retain_until(now: Timestamp, duration: Duration, max_micros: u64) -> Result<Option<Timestamp>, Anomaly> {
    match family_step::terminal_hold(now.0, duration.as_nanos(), max_micros) {
        TerminalHold::Absent => Ok(None),
        TerminalHold::AboveTier => Err(invalid("The terminal hold exceeds the tier cap")),
        TerminalHold::OutOfRange => Err(invalid("The terminal retention deadline is out of range")),
        TerminalHold::Until(end) => Ok(Some(Timestamp(end))),
    }
}

/// Directory order and the physical obligation are decided in the same turn.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DropTiming {
    pub ordered_at: Timestamp,
    pub unreadable_by: Timestamp,
}

fn retirement(last: Timestamp, clock: LocalClock, hold: Option<Timestamp>) -> Result<DropTiming, Anomaly> {
    let tick = family_step::drop_tick(last.0).ok_or_else(|| invalid("The drop time is out of range"))?;
    // Ordering can run ahead of physical time. Only logical fixtures use
    // the next directory tick as their admission clock.
    let admitted_at = match clock {
        LocalClock::External(lower) => lower.as_timestamp(),
        LocalClock::Logical => Timestamp(tick),
    };
    let start = family_step::retirement_base(admitted_at.0, hold.map(|until| until.0));
    let unreadable_by = rtdb_history::erasure_time::legal_erase_by(Timestamp(start))
        .ok_or_else(|| invalid("The drop deadline is out of range"))?;
    Ok(DropTiming { ordered_at: Timestamp(tick).max(admitted_at), unreadable_by })
}

pub struct KeptCopy {
    pub id: [u8; 16],
    pub token_key: [u8; 32],
}

impl MemoryDatabase {
    /// A host cannot shorten the legal erasure interval by omitting the
    /// terminal hold when it retires the database.
    pub fn retirement(&self, last: Timestamp, clock: LocalClock) -> Result<DropTiming, Anomaly> {
        let hold = self.terminal().and_then(|seal| seal.retention()).and_then(transition::TerminalRetention::until);
        retirement(last, clock, hold)
    }

    // A raw birth, rewind or drop would change the ledger or head without
    // publishing the same change to the directory that owns this member.
    pub(super) fn require_detached_lifecycle(&self) -> Result<(), Anomaly> {
        self.publication.require_standalone()?;
        if self.publication.membership().upgrade().is_some() {
            return Err(invalid("Order lifecycle changes through the family directory"));
        }
        Ok(())
    }

    /// A named child starts with one native control frame. Its birth never installs
    /// a user global, a retry receipt, or an external time witness.
    pub fn fork_with_birth(&self, id: Id, at: u64, token_key: [u8; 32], share: ForkShare<'_>) -> Result<Self, Anomaly> {
        self.require_detached_lifecycle()?;
        let mut family = self.erasures.lock().expect("memory erase ledger");
        self.fork_with_birth_locked(id, at, token_key, share, &mut family, None)
    }

    pub(super) fn fork_with_birth_locked(
        &self, id: Id, at: u64, token_key: [u8; 32], share: ForkShare<'_>, family: &mut super::purge::Family,
        now: Option<Timestamp>,
    ) -> Result<Self, Anomaly> {
        let basis = self.open_retained(rtdb_history::basis::BasisSelector::Exact(rtdb_value::coord::Version(at)))?;
        let retained = basis.into_coverage();
        let inherited = retained.as_ref().time;
        let stamp = retention_step::child_stamp(inherited.map(|time| time.0), self.state.time.map(|time| time.0))
            .map(Timestamp).ok_or_else(|| invalid("Child birth time exhausted"))?;
        let position = rtdb_history::basis::line_start(1, Some(self.head))
            .ok_or_else(|| invalid("Child birth position exhausted"))?;
        let mut child = self.fork_locked(id, at, token_key, share, retained, family, now)?;
        let mut state = child.state.as_ref().clone();
        state.end_shown_erased(stamp, &family.closed_units(rtdb_value::coord::DatabaseId(id)));
        state.time = Some(stamp);
        child.publish(position, state, super::Effects::default(), &super::ancestry::Step::Control);
        Ok(child)
    }
}

pub struct SubjectRequest<'a> {
    pub routes: &'a Predicate,
    pub subject: [u8; 32],
    pub scope: &'a ScopeFilter,
    pub after: Option<&'a [u8]>,
    pub grant: SubjectGrant,
    pub member_bytes: usize,
    pub cursor_bytes: usize,
}

struct SubjectCursor;

impl TokenPayload for SubjectCursor {
    const PURPOSE: &'static str = "rtdb.typed-memory/family-subject/v2";
    const MAX_BYTES: usize = 8 * rtdb_typed::model::MAX_KEY_BYTES + 512;

    fn invalid() -> Anomaly { invalid("Invalid family cursor") }
}

impl SubjectCursor {
    fn write_body<E>(
        context: [u8; 32], revision: u64, intake: u64, current: u64, position: &Option<MemberSubjectPosition>,
    ) -> Result<Vec<u8>, ScanError<E>> {
        let mut bytes = image(&CursorHeader {
            context, revision: revision.to_le_bytes(), intake: intake.to_le_bytes(), member: current.to_le_bytes(),
        });
        bincode::serialize_into(&mut bytes, position).map_err(|_| ScanError::InvalidCursor)?;
        Ok(bytes)
    }

    fn read_body<E>(bytes: &[u8]) -> Result<(CursorHeader, Option<MemberSubjectPosition>), ScanError<E>> {
        let (header, tail) = CursorHeader::restore(bytes).map_err(|_| ScanError::InvalidCursor)?;
        let position = bincode::DefaultOptions::new().with_fixint_encoding().reject_trailing_bytes()
            .with_limit(tail.len() as u64).deserialize(tail).map_err(|_| ScanError::InvalidCursor)?;
        Ok((header, position))
    }
}

#[derive(Debug)]
pub struct ScanFailure<E> {
    pub error: ScanError<E>,
    pub custody_edep: Option<u64>,
}

#[derive(Debug)]
pub enum ScanError<E> {
    InvalidCursor,
    Retired(Id),
    Member(E),
    Database(Anomaly),
}

pub struct FamilyPage {
    pub rows_scanned: u32,
    pub hits: Vec<SubjectHit>,
    pub next: Option<Vec<u8>>,
    pub custody_edep: Option<u64>,
}

impl<A: FamilyWriters> FamilySet<A> {
    /// Start at the current cohort, then use that exact epoch across every page.
    /// The caller admits each selected member under its own policy before any rows are read.
    /// A removed member's continuation can never become a position in the next member.
    pub async fn subjects<'a, E>(
        &self, root: &MemoryDatabase, request: SubjectRequest<'_>,
        mut admit: impl FnMut(Id, u64) -> Result<&'a MemoryDatabase, E>,
    ) -> Result<FamilyPage, ScanFailure<E>> {
        let mut cover = None;
        self.visit(root, request, &mut admit, &mut cover).await
            .map_err(|error| ScanFailure { error, custody_edep: cover })
    }

    async fn visit<'a, E>(
        &self, root: &MemoryDatabase, request: SubjectRequest<'_>,
        admit: &mut impl FnMut(Id, u64) -> Result<&'a MemoryDatabase, E>, observed: &mut Option<u64>,
    ) -> Result<FamilyPage, ScanError<E>> {
        let SubjectRequest { routes, subject, scope, after, grant, member_bytes, cursor_bytes } = request;
        let (family_root, roster) = self.scanned_roster(root.id, grant, member_bytes).map_err(ScanError::Database)?;
        let binding = bincode::serialize(&(root.id, routes, subject, scope)).map_err(|_| ScanError::InvalidCursor)?;
        let seal = CursorSeal {
            sealer: TokenSealer::new(root.id), key: &root.key, context: Sha256::digest(binding).into(),
            revision: self.revisions.get(&family_root).copied().unwrap_or_default(), cursor_bytes,
        };
        let read = MemberRead { routes, subject, scope, limit: grant.hits(), member_bytes };
        let place = match after {
            Some(after) => seal.resume(root.id, self.epoch, after)?,
            None => ScanPlace { intake: self.epoch, current: 0, position: None },
        };
        self.check_member(root).map_err(ScanError::Database)?;
        let mut scan = FamilyScan { place, visits: grant.visits(), rows: grant.rows(), hits: Vec::new() };
        let drained = loop {
            if let Some(drained) = self.visit_member(&read, roster, &mut scan, admit, observed).await? { break drained; }
        };
        let next = if completes(drained, scan.visits, scan.rows) { None } else { Some(seal.seal(&scan.place)?) };
        Ok(FamilyPage { rows_scanned: grant.rows() - scan.rows, hits: scan.hits, next, custody_edep: *observed })
    }

    /// The family root and members of a family by birth, for a scan that its grant funds.
    fn scanned_roster(&self, id: Id, grant: SubjectGrant, member_bytes: usize) -> Result<(Id, &BTreeMap<u64, Id>), Anomaly> {
        let family_root = self.root(id).filter(|_| self.is_family_root(id))
            .ok_or_else(|| invalid("The database is not a family root"))?;
        let roster = self.roots.get(&family_root)
            .ok_or_else(|| invalid("The database is not a family root"))?;
        if !family_step::scan_budget(grant.visits(), grant.rows(), member_bytes, grant.hits()) {
            return Err(invalid("Empty family scan budget"));
        }
        Ok((family_root, roster))
    }

    /// Reads one page of the next member. The answer says whether the scan ends here, and then whether it drained the family.
    async fn visit_member<'a, E>(
        &self, read: &MemberRead<'_>, roster: &BTreeMap<u64, Id>, scan: &mut FamilyScan,
        admit: &mut impl FnMut(Id, u64) -> Result<&'a MemoryDatabase, E>, observed: &mut Option<u64>,
    ) -> Result<Option<bool>, ScanError<E>> {
        let Some(funded) = std::num::NonZeroU32::new(scan.rows) else { return Ok(Some(false)) };
        let Some((born, id)) = scan.place.next_in(roster) else { return Ok(Some(scan.place.position.is_none())) };
        let ceiling = self.head_at(id, scan.place.intake).ok_or(ScanError::Retired(id))?;
        let database = admit(id, ceiling).map_err(ScanError::Member)?;
        if database.id != id { return Err(ScanError::Database(invalid("Family read selected another database"))); }
        self.check_member(database).map_err(ScanError::Database)?;
        let prior = scan.place.advance(born);
        let page = read.page(database, ceiling, prior, funded, observed).await.map_err(ScanError::Database)?;
        scan.rows = rows_left(scan.rows, page.rows_scanned)
            .ok_or_else(|| ScanError::Database(invalid("Exceeded the family scan allowance")))?;
        scan.place.position = page.next;
        scan.hits = page.hits;
        Ok(scan.settle(roster))
    }
}

/// What a scan asks of every member that it visits.
struct MemberRead<'r> {
    routes: &'r Predicate,
    subject: [u8; 32],
    scope: &'r ScopeFilter,
    limit: u32,
    member_bytes: usize,
}

impl MemberRead<'_> {
    /// One page of a member that answers exactly this read. Its custody bound counts even if the read fails.
    async fn page(
        &self, database: &MemoryDatabase, ceiling: u64, prior: Option<MemberSubjectPosition>, funded: std::num::NonZeroU32,
        observed: &mut Option<u64>,
    ) -> Result<SubjectPage, Anomaly> {
        let page = database
            .family_subject_member_page(self.routes, self.subject, Some(ceiling), self.limit, prior.clone(), self.scope, self.member_bytes, funded)
            .await.map_err(|error| {
                *observed = (*observed).max(error.cover);
                error.reason
            })?;
        *observed = (*observed).max(page.custody_edep);
        if !routed(self.reply(database.id, &page, &prior), Some(ceiling), page.rows_scanned, funded.get(), effective_limit(self.limit)) {
            return Err(invalid("Family page did not answer the selected member"));
        }
        Ok(page)
    }

    /// The caller selected the member by the identity of the database that it reads.
    fn reply(&self, id: Id, page: &SubjectPage, prior: &Option<MemberSubjectPosition>) -> Reply {
        Reply {
            of_member: true, ceiling: page.ceiling,
            hits: page.hits.len(), hits_fit: page.hits.iter().all(|hit| {
                hit.member_database_id.0 == id && self.routes.admits_place(&hit.place)
            }),
            next: if page.next.is_none() { Next::End } else if page.next == *prior { Next::Stuck } else { Next::Further },
        }
    }
}

/// The epoch that a scan keeps over all of its pages, and the member and position that it stands at.
struct ScanPlace {
    intake: u64,
    current: u64,
    position: Option<MemberSubjectPosition>,
}

impl ScanPlace {
    /// The next member born no later than the scan. A position stays with its own member.
    fn next_in(&self, roster: &BTreeMap<u64, Id>) -> Option<(u64, Id)> {
        let lower = if self.position.is_some() { Included(self.current) } else { Excluded(self.current) };
        roster.range((lower, Included(self.intake))).next().map(|(&born, &id)| (born, id))
    }

    /// Moves to the member born at `born`, and gives the position back if the scan already stood there.
    fn advance(&mut self, born: u64) -> Option<MemberSubjectPosition> {
        let same = std::mem::replace(&mut self.current, born) == born;
        self.position.take().filter(|_| same)
    }
}

/// One scan under its grant, whose visits and rows only fall.
struct FamilyScan {
    place: ScanPlace,
    visits: u32,
    rows: u32,
    hits: Vec<SubjectHit>,
}

impl FamilyScan {
    /// Whether the scan ends after a visit, and then whether no member is left.
    fn settle(&mut self, roster: &BTreeMap<u64, Id>) -> Option<bool> {
        match family_step::after_visit(self.visits, self.hits.len(), self.place.position.is_some()) {
            ScanStep::Resume => Some(false),
            ScanStep::CheckRoster(left) => {
                self.visits = left;
                Some(self.place.next_in(roster).is_none())
            }
            ScanStep::Visit(left) => {
                self.visits = left;
                None
            }
        }
    }
}

/// What binds a cursor: the request, the revision of the family and the key of its root.
struct CursorSeal<'r> {
    sealer: TokenSealer,
    key: &'r [u8; 32],
    context: [u8; 32],
    revision: u64,
    cursor_bytes: usize,
}

impl CursorSeal<'_> {
    fn resume<E>(&self, root: Id, epoch: u64, after: &[u8]) -> Result<ScanPlace, ScanError<E>> {
        if after.len() > self.cursor_bytes { return Err(ScanError::InvalidCursor); }
        let bytes = self.sealer.open::<SubjectCursor>(0, self.key, after).map_err(|_| ScanError::InvalidCursor)?;
        let (header, position) = SubjectCursor::read_body(bytes.as_slice())?;
        let issued = u64::from_le_bytes(header.revision);
        let intake = u64::from_le_bytes(header.intake);
        let current = u64::from_le_bytes(header.member);
        match family_step::resume_scan(header.context == self.context, issued, self.revision, intake, epoch, current, position.is_some()) {
            Resume::Invalid => Err(ScanError::InvalidCursor),
            Resume::Retired => Err(ScanError::Retired(root)),
            Resume::Admit => Ok(ScanPlace { intake, current, position }),
        }
    }

    fn seal<E>(&self, place: &ScanPlace) -> Result<Vec<u8>, ScanError<E>> {
        let body = SubjectCursor::write_body(self.context, self.revision, place.intake, place.current, &place.position)?;
        let bytes = self.sealer.seal::<SubjectCursor>(0, self.key, &body).map_err(ScanError::Database)?.into_bytes();
        if bytes.len() > self.cursor_bytes { return Err(ScanError::Database(invalid("Family cursor exceeds its budget"))); }
        Ok(bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn intake_includes_its_own_turn_and_trimming_keeps_the_floor() {
        let (root, peer) = ([1; 16], [2; 16]);
        let mut directory = Families::default();
        directory.begin().unwrap().birth(root, None, 2).unwrap();
        directory.begin().unwrap().birth(peer, Some(root), 3).unwrap();
        directory.begin().unwrap().observe(root, 4, 0).unwrap();
        directory.begin().unwrap().observe(root, 9, 0).unwrap();
        assert_eq!(directory.head_at(root, 0), None);
        assert_eq!(directory.head_at(root, 1), Some(2));
        assert_eq!(directory.head_at(root, 2), Some(2));
        assert_eq!(directory.head_at(root, 3), Some(4));
        directory.trim(root, 4).unwrap();
        assert_eq!(directory.head_at(root, 2), None);
        assert_eq!(directory.head_at(root, 3), Some(4));
        assert_eq!(directory.head_at(root, 4), Some(9));
        assert_eq!(directory.head_at(root, u64::MAX), Some(9));
    }

    #[test]
    fn terminal_retention_preserves_submicrosecond_holds_and_checks_both_ranges() {
        let last = Timestamp(i64::MAX);
        assert_eq!(retain_until(last, Duration::ZERO, 0).unwrap(), None);
        assert_eq!(retain_until(last, Duration::from_nanos(999), 0).unwrap(), Some(last));
        assert_eq!(retain_until(Timestamp(-1), Duration::from_nanos(1999), 1).unwrap(), Some(Timestamp(0)));
        assert!(retain_until(Timestamp(0), Duration::from_micros(2), 1).is_err());
        assert!(retain_until(last, Duration::from_micros(1), 1).is_err());
        assert!(retain_until(Timestamp(i64::MIN), Duration::from_micros(1_u64 << 63), u64::MAX).is_err());
        assert!(retirement(last, LocalClock::Logical, None).is_err());
        assert!(retirement(Timestamp(0), LocalClock::Logical, Some(last)).is_err());
        for hold in [None, Some(Timestamp(0)), Some(Timestamp(1)), Some(Timestamp(2))] {
            let DropTiming { ordered_at, unreadable_by } = retirement(Timestamp(0), LocalClock::Logical, hold).unwrap();
            assert_eq!(ordered_at, Timestamp(1));
            let start = hold.unwrap_or(ordered_at).max(ordered_at);
            assert_eq!(Some(unreadable_by), rtdb_history::erasure_time::legal_erase_by(start));
        }
    }

    #[test]
    fn a_drop_deadline_uses_witnessed_admission_even_when_order_lags_or_leads() {
        let admission = Timestamp(4_000_000_000_000);
        let clock = LocalClock::external(admission);
        for last in [Timestamp(1), admission, Timestamp(i64::MAX - 1)] {
            for hold in [None, Some(Timestamp(5)), Some(Timestamp(admission.0 + 100))] {
                let retirement = retirement(last, clock, hold).unwrap();
                assert_eq!(retirement.ordered_at, Timestamp(last.0 + 1).max(admission));
                let start = hold.unwrap_or(admission).max(admission);
                assert_eq!(Some(retirement.unreadable_by), rtdb_history::erasure_time::legal_erase_by(start));
            }
        }
        assert!(retirement(Timestamp(0), LocalClock::external(Timestamp(i64::MAX)), None).is_err());
    }

    #[test]
    fn reopened_heads_stay_in_their_birth_window_and_descendants_inherit_the_path() {
        let (root, parent, child) = ([1; 16], [2; 16], [3; 16]);
        let reopen = |born, at, ancestors| {
            let preparation = Preparation { key: None, began_millis: 0 };
            let attached = Origin::Fork {
                source: FamilyCut { database: root, position: 0, time: None }, kind: ForkKind::WholeBranch, feed_key: None,
                admission: ForkAdmission { preparation, attached_at: Some(Timestamp(0)) },
            };
            let reserved = Origin::Fork {
                source: FamilyCut { database: parent, position: 1, time: Some(Timestamp(1)) },
                kind: ForkKind::WholeBranch, feed_key: None, admission: ForkAdmission { preparation, attached_at: None },
            };
            let image: Snapshot = (5, vec![], vec![
                (root, root, 1, vec![], Heads::from([(1, 0)]), (None, None)),
                (parent, root, 3, vec![root], Heads::from([(3, 1)]), attached.stored()),
                (child, root, born, ancestors, Heads::from([(at, 2)]), reserved.stored()),
            ], WriterMode::Standalone);
            Families::reopen(&bincode::serialize(&image).unwrap())
        };
        assert!(reopen(4, 5, vec![root, parent]).is_ok());
        assert!(reopen(0, 5, vec![root]).is_err());
        assert!(reopen(3, 3, vec![root]).is_err());
        assert!(reopen(2, 5, vec![root, parent]).is_err());
        assert!(reopen(4, 3, vec![root, parent]).is_err());
        assert!(reopen(4, 6, vec![root, parent]).is_err());
        assert!(reopen(4, 5, vec![parent]).is_err());
        assert!(reopen(4, 5, vec![root, root]).is_err());
        assert!(reopen(4, 5, vec![root, child]).is_err());
    }

    #[test]
    fn registered_parent_cannot_create_an_untracked_lease() {
        let root = MemoryDatabase::create([1; 16], [1; 32]);
        let mut directory = Families::default();
        directory.register_root(&root, None).unwrap();
        assert!(root.fork([2; 16], 0, [2; 32], ForkShare::Continue).is_err());
        assert!(root.fork_with_birth([2; 16], 0, [2; 32], ForkShare::Continue).is_err());
        directory.export_full_snapshot_bytes([&root]).unwrap();
        let copy = KeptCopy { id: [2; 16], token_key: [2; 32] };
        let child = directory.fork(&root, 0, copy, ForkShare::Continue).unwrap();
        assert_eq!(directory.next_reservation(), directory.preparation(child.id).map(Preparation::deadline));
    }

    #[test]
    fn stalled_logical_parent_does_not_hide_another_familys_deadline() {
        let mut directory = Families::default();
        let mut members = Vec::new();
        for n in [1, 2] {
            let root = MemoryDatabase::create([n; 16], [n; 32]);
            directory.register_root(&root, None).unwrap();
            let copy = KeptCopy { id: [n + 2; 16], token_key: [n + 2; 32] };
            let child = directory.fork(&root, 0, copy, ForkShare::Branch(None)).unwrap();
            members.extend([root, child]);
        }
        let deadline = directory.next_reservation().unwrap();
        let ordered = |parent, _| if parent == [1; 16] { Some(Timestamp(0)) } else { Some(deadline) };
        assert!(directory.due_reservation(LocalClock::Logical, ordered).is_none());
        let (id, _, lower) = directory.due_reservation(LocalClock::Logical, ordered).unwrap();
        assert_eq!(id, [4; 16]);
        assert_eq!(lower.as_timestamp(), deadline);
        assert_eq!(directory.reservation_count(), 2);
        assert!(directory.attach_fork_at(&members[3], lower).is_err());
        assert_eq!(directory.reservation_count(), 2);
        let live = LocalClock::Logical.witness(Some(Timestamp(0))).unwrap();
        directory.attach_fork_at(&members[1], live).unwrap();
        assert_eq!(directory.reservation_count(), 1);
    }

    #[test]
    fn retiring_an_unborn_slot_blocks_every_birth_without_creating_a_lineage() {
        use super::transition::{Discard, ForkReservation};

        let (root, child) = ([1; 16], [2; 16]);
        let mut directory = Families::default();
        let closed = directory.discard_fork(child, None, ForkReservation::Unborn).unwrap();
        assert!(matches!(closed, Discard::Closed(fence) if fence.birth.is_none() && fence.expired_at().is_none()));
        assert!(directory.is_empty());
        assert_eq!(directory.epoch(), 0);
        let mut directory = Families::reopen(&directory.snapshot().unwrap()).unwrap();
        assert!(directory.retired_unborn(child));
        assert!(directory.begin().unwrap().birth(child, None, 0).is_err());
        assert!(directory.register_root(&MemoryDatabase::create(child, [7; 32]), None).is_err());
        let mut parent = MemoryDatabase::create(root, [8; 32]);
        directory.register_root(&parent, None).unwrap();
        let copy = || KeptCopy { id: child, token_key: [7; 32] };
        let cut = parent.family_cut();
        assert!(directory.fork(&parent, 0, copy(), ForkShare::Branch(None)).is_err());
        assert!(directory.restore(&mut parent, cut, Some(copy())).is_err());
        assert!(directory.begin().unwrap().birth(child, Some(root), 0).is_err());
        assert_eq!(directory.epoch(), 1);
        assert_eq!(parent.family_cut(), cut);
        assert!(directory.discard_fork(root, None, ForkReservation::Born(&mut parent)).is_err());
        assert_eq!(directory.discard_fork(root, None, ForkReservation::Unborn).unwrap(), Discard::Occupied);
        assert_eq!(directory.discard_fork(child, None, ForkReservation::Unborn).unwrap(), Discard::Spent);
        let mut image: Snapshot = bincode::deserialize(&directory.snapshot().unwrap()).unwrap();
        image.1.push((child, image.1[0].1));
        assert!(Families::reopen(&bincode::serialize(&image).unwrap()).is_err());
        image.1.pop();
        image.1.push((root, image.1[0].1));
        assert!(Families::reopen(&bincode::serialize(&image).unwrap()).is_err());
        let branch = [3; 16];
        let mut hidden = directory.fork(
            &parent, 0, KeptCopy { id: branch, token_key: [9; 32] }, ForkShare::Branch(None),
        ).unwrap();
        assert!(!directory.published(branch));
        let closed = directory.discard_fork(branch, None, ForkReservation::Born(&mut hidden)).unwrap();
        assert!(matches!(closed, Discard::Closed(fence) if fence.birth.unwrap().source == cut));
        let bytes = directory.export_full_snapshot_bytes([&parent]).unwrap();
        let (mut opened, _) = Families::from_full_snapshot_bytes(&BTreeMap::from([(root, [8; 32])]), &bytes).unwrap();
        assert!(opened.retired_member(branch));
        assert!(!opened.retired_by_drop(branch));
        assert!(opened.retire(root));
        let opened = Families::reopen(&opened.snapshot().unwrap()).unwrap();
        assert!(opened.retired_member(root));
        assert!(opened.retired_by_drop(root));
        assert!(opened.retired_unborn(child));
        assert!(!opened.retired_by_drop(child));
    }

    #[test]
    fn only_attach_publishes_a_reserved_fork_across_reopen() {
        use super::transition::{Discard, ForkReservation};

        let (root, child, next) = ([1; 16], [2; 16], [3; 16]);
        let db = MemoryDatabase::create(root, [7; 32]);
        let mut directory = Families::default();
        directory.register_root(&db, None).unwrap();
        let branch = directory.fork(
            &db, 0, KeptCopy { id: child, token_key: [8; 32] }, ForkShare::Branch(None),
        ).unwrap();
        let mut unbound = Families::reopen(&directory.snapshot().unwrap()).unwrap();
        assert!(unbound.attach_fork(&branch).is_err());
        let keys = BTreeMap::from([(root, [7; 32]), (child, [8; 32])]);
        let bytes = directory.export_full_snapshot_bytes([&db, &branch]).unwrap();
        let (mut directory, mut opened) = Families::from_full_snapshot_bytes(&keys, &bytes).unwrap();
        assert!(directory.attach_fork(&branch).is_err());
        let db = opened.remove(&root).unwrap();
        let mut branch = opened.remove(&child).unwrap();
        assert_eq!(directory.route(child), Some(MemberRoute::Reserved));
        assert!(directory.published(root));
        assert!(!directory.published(child));
        assert!(directory.attach_fork(&db).is_err());
        assert!(directory.drop_member(&mut branch).is_err());
        assert_eq!(directory.route(child), Some(MemberRoute::Reserved));
        assert!(directory.control(&mut branch, |_| ()).is_err());
        let next_copy = || KeptCopy { id: next, token_key: [9; 32] };
        let cut = branch.family_cut();
        assert!(directory.fork(&branch, cut.position, next_copy(), ForkShare::Branch(None)).is_err());
        assert!(directory.restore(&mut branch, cut, None).is_err());

        directory.attach_fork(&branch).unwrap();
        let bytes = directory.export_full_snapshot_bytes([&db, &branch]).unwrap();
        let (mut directory, mut opened) = Families::from_full_snapshot_bytes(&keys, &bytes).unwrap();
        let mut branch = opened.remove(&child).unwrap();
        assert_eq!(directory.route(child), Some(MemberRoute::Attached));
        assert!(directory.published(child));
        assert_eq!(directory.discard_fork(child, None, ForkReservation::Born(&mut branch)).unwrap(), Discard::AttachSelected);
        directory.control(&mut branch, |_| ()).unwrap();
        assert!(directory.fork(&branch, cut.position, next_copy(), ForkShare::Branch(None)).is_ok());
    }

    fn genesis_claim(key: [u8; 32]) -> rtdb_frame_evidence::fence_evidence::ForkClaim {
        rtdb_frame_evidence::fence_evidence::ForkClaim {
            key, feed_key: Some([9; 32]),
            source: rtdb_frame_evidence::fence_evidence::ForkSource {
                parent: [1; 16], filtered: false,
                cut: rtdb_value::coord::TerminalCut { position: 0, time_micros: None },
            },
        }
    }

    #[test]
    fn an_invalid_unborn_key_cannot_become_an_unkeyed_discard() {
        use transition::ForkReservation;
        use rtdb_domain::retry_identity::lifecycle_key;

        let child = [2; 16];
        let malformed = lifecycle_key(u64::MAX, [5; 24]);
        let mut directory = Families::default();
        assert!(directory.discard_fork(child, Some(genesis_claim(malformed)), ForkReservation::Unborn).is_err());
        assert!(directory.fresh(child));
        assert_eq!(directory.fork_order_count(), 0);
        let key = lifecycle_key(0, [5; 24]);
        directory.discard_fork(child, Some(genesis_claim(key)), ForkReservation::Unborn).unwrap();
        let bytes = directory.snapshot().unwrap();
        let opened = Families::reopen(&bytes).unwrap();
        assert_eq!(opened.fork_order_count(), 1);
        let claim = genesis_claim(key);
        assert_eq!(opened.fork_closure(child, Some(claim)).unwrap().unborn_discard(), Some(claim));
        let mut wrong = claim;
        wrong.source.filtered = true;
        assert!(opened.fork_closure(child, Some(wrong)).is_none());
        wrong = claim;
        wrong.source.parent = [4; 16];
        assert!(opened.fork_closure(child, Some(wrong)).is_none());
        wrong = claim;
        wrong.source.cut = rtdb_value::coord::TerminalCut { position: 1, time_micros: Some(0) };
        assert!(opened.fork_closure(child, Some(wrong)).is_none());
        assert!(opened.fork_closure(child, Some(rtdb_frame_evidence::fence_evidence::ForkClaim { feed_key: None, ..claim })).is_none());
        let mut image: Snapshot = bincode::deserialize(&bytes).unwrap();
        let mut missing = image.clone();
        let (_, (_, _, Some((_, _, _, target)))) = &mut missing.1[0] else { panic!("missing retirement") };
        *target = None;
        assert!(Families::reopen(&bincode::serialize(&missing).unwrap()).is_err());
        let (_, (_, _, Some((stored, _, _, _)))) = &mut image.1[0] else { panic!("missing retirement") };
        *stored = Some(malformed);
        assert!(Families::reopen(&bincode::serialize(&image).unwrap()).is_err());
    }

    #[test]
    fn expiry_requires_the_original_clock_and_reopens_without_a_host_verdict() {
        use super::transition::{Discard, ForkReplay, ForkReservation};
        use rtdb_domain::{birth::LIFECYCLE_RETRY_MILLIS, lapse::WitnessedLower, retry_identity::lifecycle_key};

        let (root, child, vacant) = ([1; 16], [2; 16], [3; 16]);
        let key = lifecycle_key(0, [8; 24]);
        let lower = |at| WitnessedLower::from_persisted_widened(Timestamp(at));
        let horizon = LIFECYCLE_RETRY_MILLIS as i64;
        let mut directory = Families::default();
        let db = MemoryDatabase::create(root, [7; 32]);
        directory.register_root(&db, None).unwrap();
        let copy = || KeptCopy { id: child, token_key: [8; 32] };
        let prepare = |directory: &mut Families, began| directory.fork_at_time(
            &db, 0, transition::ForkOrder { child: copy(), feed_key: Some([9; 32]), preparation: Preparation::keyed(key, began) },
            ForkShare::Branch(None), Timestamp(0),
        );
        assert!(prepare(&mut directory, horizon).is_err());
        assert!(prepare(&mut directory, i64::MIN).is_err());
        let mut hidden = prepare(&mut directory, horizon - 1).unwrap();
        let due = directory.next_reservation().unwrap().0;
        assert!(directory.expire_fork(child, Some(genesis_claim(key)), ForkReservation::Born(&mut hidden), lower(due - 1)).is_err());
        assert!(directory.discard_fork(child, Some(genesis_claim([7; 32])), ForkReservation::Born(&mut hidden)).is_err());
        let mut wrong = genesis_claim(key);
        wrong.source.filtered = true;
        assert!(directory.discard_fork(child, Some(wrong), ForkReservation::Born(&mut hidden)).is_err());
        let result = directory.expire_fork(child, Some(genesis_claim(key)), ForkReservation::Born(&mut hidden), lower(due)).unwrap();
        let Discard::Closed(expiry) = result else { panic!("missing prepared expiry") };
        assert_eq!(expiry.expired_at(), Some(Timestamp(due)));
        assert!(!expiry.never_admitted());
        let other = Some(genesis_claim(lifecycle_key(0, [9; 24])));
        assert!(directory.expire_fork(vacant, other, ForkReservation::Unborn, lower(horizon * 1_000 - 1)).is_err());
        directory.expire_fork(vacant, other, ForkReservation::Unborn, lower(horizon * 1_000)).unwrap();
        let bytes = directory.snapshot().unwrap();
        let opened = Families::reopen(&bytes).unwrap();
        assert_eq!(opened.replay_fork(child, None, Some(genesis_claim(key)), None::<u8>).unwrap(), ForkReplay::Closed(expiry));
        assert!(opened.fork_closure(child, Some(wrong)).is_none());
        assert!(opened.matches_retired_fork(child, db.family_cut(), Some([9; 32])));
        assert!(!opened.matches_retired_fork(child, db.family_cut(), None));
        assert!(opened.fork_closure(vacant, other).unwrap().never_admitted());
        assert_eq!(opened.fork_closure(vacant, other).unwrap().unborn_discard(), None);
        assert_eq!(opened.fork_closure(vacant, Some(genesis_claim(key))), None);

        let mut image: Snapshot = bincode::deserialize(&bytes).unwrap();
        for wrong in [child, [4; 16]] {
            let mut changed = image.clone();
            let (_, (Some((_, (_, Some(source)))), _, _)) = &mut changed.1[0] else { panic!("missing birth") };
            source.0 = wrong;
            assert!(Families::reopen(&bincode::serialize(&changed).unwrap()).is_err());
        }
        let (_, (_, _, Some((_, _, expired, _)))) = &mut image.1[0] else { panic!("missing retirement") };
        *expired = Some(Timestamp(due - 1));
        assert!(Families::reopen(&bincode::serialize(&image).unwrap()).is_err());
    }

    #[test]
    fn attachment_consumes_the_timer_without_losing_the_key_or_its_clock() {
        use transition::{ForkReplay, ForkReservation};
        use rtdb_domain::{birth::reservation_end, lapse::WitnessedLower, retry_identity::lifecycle_key};

        let lower = |micros| WitnessedLower::from_persisted_widened(Timestamp(micros));
        let key = lifecycle_key(0, [3; 24]);
        let (root, child, vacant) = ([1; 16], [2; 16], [3; 16]);
        let mut directory = Families::default();
        let db = MemoryDatabase::create(root, [7; 32]);
        directory.register_root(&db, None).unwrap();
        let preparation = Preparation::keyed(key, 1);
        let prepare = |directory: &mut Families, id| directory.fork_at_time(
            &db, 0, transition::ForkOrder { child: KeptCopy { id, token_key: [8; 32] }, feed_key: Some([9; 32]), preparation },
            ForkShare::Branch(None), Timestamp(1_000),
        );
        use rtdb_domain::lapse::ForkWindow;
        assert_eq!(directory.fork_window(child, key), Ok(ForkWindow::Unseen { issued_millis: 0 }));
        let branch = prepare(&mut directory, child).unwrap();
        assert_eq!(directory.fork_window(child, key), Ok(ForkWindow::Prepared { began_millis: 1 }));
        assert_eq!(directory.fork_window(vacant, key), Err(ForkWindowRefusal::KeyConflict));
        assert_eq!(directory.fork_window(child, [7; 32]), Err(ForkWindowRefusal::Occupied));
        assert!(prepare(&mut directory, vacant).is_err());
        assert!(directory.attach_fork_at(&branch, lower(999)).is_err());
        directory.attach_fork_at(&branch, lower(1_000)).unwrap();
        let bytes = directory.export_full_snapshot_bytes([&db, &branch]).unwrap();
        let keys = BTreeMap::from([(root, [7; 32]), (child, [8; 32])]);
        let (mut opened, mut members) = Families::from_full_snapshot_bytes(&keys, &bytes).unwrap();
        assert_eq!(opened.reservation_count(), 0);
        assert_eq!(opened.preparation(child), None);
        assert_eq!(opened.fork_window(child, key), Ok(ForkWindow::Attached));
        assert_eq!(opened.fork_order_count(), 1);
        assert_eq!(opened.fork_admission(child), Some(ForkAdmission { preparation, attached_at: Some(Timestamp(1_000)) }));
        assert_eq!(opened.replay_fork(child, members.get(&child), Some(genesis_claim(key)), Some(1)).unwrap(), ForkReplay::Born(1));
        assert!(opened.replay_fork(child, members.get(&child), Some(genesis_claim([7; 32])), Some(1)).is_err());
        assert!(opened.discard_fork(vacant, Some(genesis_claim(key)), ForkReservation::Unborn).is_err());
        for stamp in [999, reservation_end(1) * 1_000] {
            let mut image: Snapshot = bincode::deserialize(&opened.snapshot().unwrap()).unwrap();
            let entry = image.2.iter_mut().find(|row| row.0 == child).unwrap();
            let (_, Some((_, _, _, Some((_, _, _, _, attached_at))))) = &mut entry.5 else { panic!("missing fork admission") };
            *attached_at = Some(Timestamp(stamp));
            assert!(Families::reopen(&bincode::serialize(&image).unwrap()).is_err());
        }
        opened.drop_member(members.get_mut(&child).unwrap()).unwrap();
        let mut dropped = Families::reopen(&opened.snapshot().unwrap()).unwrap();
        assert_eq!(dropped.fork_window(child, key), Err(ForkWindowRefusal::Spent));
        assert_eq!(dropped.fork_order_count(), 1);
        assert!(dropped.holds_fork_order(child, key));
        assert!(dropped.matches_retired_fork(child, db.family_cut(), Some([9; 32])));
        assert!(!dropped.matches_retired_fork(child, db.family_cut(), None));
        assert!(dropped.retired_by_drop(child));
        let mut claim = genesis_claim(key);
        assert!(dropped.matches_spent_fork(child, claim));
        claim.source.filtered = true;
        assert!(!dropped.matches_spent_fork(child, claim));
        assert_eq!(dropped.replay_fork(child, None, Some(genesis_claim(key)), None::<u8>).unwrap(), ForkReplay::Spent);
        assert!(dropped.discard_fork(vacant, Some(genesis_claim(key)), ForkReservation::Unborn).is_err());
    }

    #[test]
    fn replay_joins_the_receipt_with_the_childs_current_standing() {
        use super::transition::{Discard, ForkReplay, ForkReservation};

        let (root, child, next, vacant) = ([1; 16], [2; 16], [3; 16], [4; 16]);
        let mut directory = Families::default();
        let db = MemoryDatabase::create(root, [7; 32]);
        directory.register_root(&db, None).unwrap();
        assert_eq!(directory.replay_fork(child, None, None, None::<u8>).unwrap(), ForkReplay::Vacant);
        assert!(directory.replay_fork(child, None, None, Some(1)).is_err());

        let mut branch = directory.fork(
            &db, 0, KeptCopy { id: child, token_key: [8; 32] }, ForkShare::Branch(None),
        ).unwrap();
        assert_eq!(directory.replay_fork(child, Some(&branch), None, None::<u8>).unwrap(), ForkReplay::Occupied);
        assert_eq!(directory.replay_fork(child, Some(&branch), None, Some(1)).unwrap(), ForkReplay::Born(1));
        assert!(directory.replay_fork(child, Some(&db), None, Some(1)).is_err());
        assert!(directory.replay_fork(child, None, None, None::<u8>).is_err());
        directory.attach_fork(&branch).unwrap();
        let successor = directory.fork(
            &branch, branch.family_cut().position, KeptCopy { id: next, token_key: [9; 32] }, ForkShare::Continue,
        ).unwrap();
        let closing = branch.family_cut();
        directory.attach_fork(&successor).unwrap();
        directory.seal_successor(branch.standalone_writer(), closing, successor.standalone_writer(), transition::TerminalRetention::NONE).unwrap();
        assert_eq!(directory.replay_fork(child, Some(&branch), None, Some(1)).unwrap(), ForkReplay::Spent);
        directory.drop_member(&mut branch).unwrap();
        let key = rtdb_domain::retry_identity::lifecycle_key(0, [8; 24]);
        directory.discard_fork(vacant, Some(genesis_claim(key)), ForkReservation::Unborn).unwrap();

        let bytes = directory.export_full_snapshot_bytes([&db, &successor]).unwrap();
        let keys = BTreeMap::from([(root, [7; 32]), (next, [9; 32])]);
        let (mut opened, _) = Families::from_full_snapshot_bytes(&keys, &bytes).unwrap();
        for id in [child, vacant] {
            assert_eq!(opened.replay_fork(id, None, None, None::<u8>).unwrap(), ForkReplay::Spent);
            assert_eq!(opened.discard_fork(id, None, ForkReservation::Unborn).unwrap(), Discard::Spent);
        }
        assert_eq!(opened.replay_fork(child, None, None, Some(1)).unwrap(), ForkReplay::Spent);
        let closed = opened.fork_closure(vacant, Some(genesis_claim(key))).unwrap();
        assert!(closed.birth.is_none() && closed.expired_at().is_none() && !closed.never_admitted());
        assert_eq!(opened.replay_fork(vacant, None, Some(genesis_claim(key)), None::<u8>).unwrap(), ForkReplay::Closed(closed));
        assert_eq!(opened.replay_fork(vacant, None, Some(genesis_claim(key)), Some(1)).unwrap(), ForkReplay::Closed(closed));
        assert_eq!(opened.replay_fork(vacant, None, Some(genesis_claim([9; 32])), None::<u8>).unwrap(), ForkReplay::Spent);
    }

    #[test]
    fn a_retirement_spends_one_birth_and_preserves_its_revision_on_reopen() {
        let (root, child) = ([1; 16], [2; 16]);
        let mut directory = Families::default();
        directory.begin().unwrap().birth(root, None, 0).unwrap();
        let mut turn = directory.begin().unwrap();
        turn.birth(child, Some(root), 1).unwrap();
        assert!(turn.birth([3; 16], Some(root), 1).is_err());
        assert!(directory.retire(root));
        assert!(!directory.retire(root));
        let mut opened = Families::reopen(&directory.snapshot().unwrap()).unwrap();
        assert_eq!(opened.revisions.get(&root), Some(&1));
        assert_eq!(opened.root(child), Some(root));
        assert!(opened.retire(child));
        assert_eq!(opened.revisions.get(&root), Some(&2));
        assert_eq!(opened.epoch(), 2);
        let bad: Snapshot = (1, opened.retired.into_iter().map(|(id, entry)| (id, entry.store())).collect(), vec![], WriterMode::Standalone);
        assert!(Families::reopen(&bincode::serialize(&bad).unwrap()).is_err());
    }

    #[test]
    fn family_cursor_coordinates_end_at_the_exact_member_position_boundary() {
        use rtdb_typed::read::SubjectCandidatePosition;
        let context = [0x42; 32];
        let revision = u64::MAX;
        let intake = 0x0102_0304_0506_0708_u64;
        let current = 0x1122_u64;
        for key in [
            None,
            Some(MemberSubjectPosition { table: 1, ..Default::default() }),
            Some(MemberSubjectPosition {
                table: 0, part: 0,
                after: Some(SubjectCandidatePosition { suffix: vec![3, 0], place: vec![0, 1, 0] }),
            }),
        ] {
            let mut bytes = SubjectCursor::write_body::<()>(context, revision, intake, current, &key).unwrap();
            assert_eq!(bytes, bincode::serialize(&(context, revision, intake, current, &key)).unwrap());
            let (header, position) = SubjectCursor::read_body::<()>(&bytes).unwrap();
            assert_eq!(header.context, context);
            assert_eq!(u64::from_le_bytes(header.revision), revision);
            assert_eq!(u64::from_le_bytes(header.intake), intake);
            assert_eq!(u64::from_le_bytes(header.member), current);
            assert_eq!(position, key);
            for end in 0..bytes.len() {
                assert!(matches!(SubjectCursor::read_body::<()>(&bytes[..end]), Err(ScanError::InvalidCursor)));
            }
            bytes.push(0);
            assert!(matches!(SubjectCursor::read_body::<()>(&bytes), Err(ScanError::InvalidCursor)));
        }
    }

    #[test]
    fn the_last_turn_coalesces_heads_and_preserves_a_stationary_floor() {
        let root = [1; 16];
        let mut directory = Families { epoch: u64::MAX - 2, ..Families::default() };
        directory.begin().unwrap().birth(root, None, 2).unwrap();
        let mut turn = directory.begin().unwrap();
        turn.observe(root, 3, 0).unwrap();
        turn.observe(root, 4, 0).unwrap();
        assert!(turn.observe(root, 3, 0).is_err());
        assert!(turn.observe(root, 4, 5).is_err());
        let mut reopened = Families::reopen(&directory.snapshot().unwrap()).unwrap();
        assert_eq!(reopened.head_at(root, u64::MAX - 1), Some(2));
        assert_eq!(reopened.head_at(root, u64::MAX), Some(4));
        assert!(reopened.check_turn().is_err());
        assert!(reopened.begin().is_err());
        assert_eq!(reopened.epoch(), u64::MAX);
        reopened.trim(root, 4).unwrap();
        assert_eq!(reopened.head_at(root, u64::MAX - 1), None);
        assert_eq!(reopened.head_at(root, u64::MAX), Some(4));
    }

    #[test]
    fn restoring_the_current_cut_does_not_spend_a_turn_or_advance_an_epoch() {
        let root = [1; 16];
        let mut db = MemoryDatabase::create(root, [9; 32]);
        let original = db.family_cut();
        let mut directory = Families::default();
        directory.register_root(&db, None).unwrap();
        directory.epoch = u64::MAX;
        let before = db.export_full_snapshot_bytes().unwrap();
        let outcome = directory.restore(&mut db, original, None).unwrap();
        assert!(outcome.marker.is_none() && outcome.copy.is_none());
        assert!(db.restore(0, Timestamp::MIN).is_err());
        assert!(db.drop_database().is_err());
        assert_eq!(db.export_full_snapshot_bytes().unwrap(), before);
        assert!(directory.restore(&mut db, original, Some(KeptCopy { id: [2; 16], token_key: [2; 32] })).is_err());
        assert_eq!(db.export_full_snapshot_bytes().unwrap(), before);
    }

    #[test]
    fn identical_database_and_head_never_authorize_another_opening() {
        let id = [1; 16];
        let key = [9; 32];
        let mut db = MemoryDatabase::create(id, key);
        let mut directory = Families::default();
        directory.register_root(&db, None).unwrap();
        assert!(Families::default().register_root(&db, None).is_err());
        let mut projection = directory.clone();
        assert!(projection.control(&mut db, |_| ()).is_err());
        let mut foreign = MemoryDatabase::create(id, key);
        let mut detached = db.fork_snapshot();
        for other in [&mut foreign, &mut detached] {
            assert_eq!(other.family_cut(), db.family_cut());
            assert!(directory.control(other, |_| -> () { panic!("foreign member admitted") }).is_err());
            assert!(directory.trim_member(other).is_err());
            assert!(directory.fork_members([&*other]).is_err());
            assert!(directory.export_full_snapshot_bytes([&*other]).is_err());
            assert!(directory.restore(other, db.family_cut(), None).is_err());
            assert!(directory.drop_member(other).is_err());
        }
        let mut swapped = db.fork_snapshot();
        assert!(directory.control(&mut db, |root| std::mem::swap(root, &mut swapped)).is_err());
        std::mem::swap(&mut db, &mut swapped);
        directory.control(&mut db, |_| ()).unwrap();
        assert_eq!(directory.epoch(), 1);
    }

    #[test]
    fn same_cut_forgeries_cannot_consume_or_attach_a_fork() {
        use transition::ForkReservation;

        let mut directory = Families::default();
        let db = MemoryDatabase::create([1; 16], [1; 32]);
        directory.register_root(&db, None).unwrap();
        let child = [2; 16];
        let actual = directory.fork(
            &db, 0, KeptCopy { id: child, token_key: [2; 32] }, ForkShare::Branch(None),
        ).unwrap();
        let mut substitute = actual.fork_snapshot();
        assert!(directory.attach_fork(&substitute).is_err());
        assert!(directory.discard_fork(child, None, ForkReservation::Born(&mut substitute)).is_err());
        assert_eq!(directory.route(child), Some(MemberRoute::Reserved));
        directory.attach_fork(&actual).unwrap();
        assert!(directory.discard_fork(child, None, ForkReservation::Born(&mut substitute)).is_err());
        assert_eq!(directory.route(child), Some(MemberRoute::Attached));
    }

    #[test]
    fn control_records_a_lost_reply_and_reserves_capacity_before_writing() {
        let mut directory = Families::default();
        let mut db = MemoryDatabase::create([1; 16], [9; 32]);
        directory.register_root(&db, None).unwrap();
        directory.epoch = u64::MAX - 1;
        directory.control(&mut db, |_| ()).unwrap();
        assert_eq!(directory.epoch(), u64::MAX - 1);
        let reply = directory.control(&mut db, |db| {
            db.publish_control(1, Timestamp(1));
            Err::<(), _>("lost")
        }).unwrap();
        assert_eq!(reply, Err("lost"));
        assert_eq!(directory.head_at(db.id, u64::MAX), Some(1));
        assert!(directory.control(&mut db, |db| db.publish_control(2, Timestamp(2))).is_err());
        assert_eq!(db.family_cut().position, 1);
    }

    #[test]
    fn a_kept_copy_preserves_the_prior_head_across_rewind_and_reopen() {
        let (root, child) = ([1; 16], [2; 16]);
        let mut db = MemoryDatabase::create(root, [7; 32]);
        let mut directory = Families::default();
        directory.register_root(&db, None).unwrap();
        let genesis = db.family_cut();
        directory.control(&mut db, |db| db.publish_control(1, Timestamp(23))).unwrap();
        let prior = db.family_cut();
        let decision = directory.restore(&mut db, genesis, Some(KeptCopy { id: child, token_key: [8; 32] })).unwrap();
        assert_eq!(decision.source, prior);
        assert_eq!(decision.source.rewind_time(), db.restore_history().last().unwrap().marker_commit);
        let mut copy = decision.copy.unwrap();
        let bytes = directory.export_full_snapshot_bytes([&db, &copy]).unwrap();
        let keys = BTreeMap::from([(root, [7; 32]), (child, [8; 32])]);
        let (mut opened, members) = Families::from_full_snapshot_bytes(&keys, &bytes).unwrap();
        assert_eq!(opened.parent_cut(root), None);
        assert_eq!(opened.parent_cut(child), Some(prior));
        assert!(opened.matches_restore_source(genesis, decision.source, Some(child)));
        assert!(opened.matches_restore_source(prior, decision.source, Some(child)));
        assert!(!opened.matches_restore_source(genesis, genesis, Some(child)));
        assert!(!opened.matches_restore_source(genesis, FamilyCut { time: Some(Timestamp(22)), ..prior }, Some(child)));
        assert!(!opened.matches_restore_source(FamilyCut { database: child, ..genesis }, prior, None));
        assert_eq!(opened.fork_source(child), None);
        assert!(opened.listed_under(child, root));
        assert!(!opened.matches_fork(&members[&child], prior, ForkShare::Branch(None), None).unwrap());
        for wrong in [FamilyCut { database: child, ..prior }, FamilyCut { time: Some(Timestamp(24)), ..prior }] {
            opened.members.get_mut(&child).unwrap().origin = Origin::Kept(wrong);
            assert!(opened.export_full_snapshot_bytes(members.values()).is_err());
        }
        directory.drop_member(&mut copy).unwrap();
        let retired = Families::reopen(&directory.snapshot().unwrap()).unwrap();
        assert!(retired.matches_restore_source(genesis, prior, Some(child)));
        assert!(!retired.matches_restore_source(genesis, genesis, Some(child)));
        assert!(!retired.listed_under(child, root));
    }

    #[test]
    fn a_kept_head_copy_is_not_an_attached_successor() {
        let root = [1; 16];
        let mut db = MemoryDatabase::create(root, [9; 32]);
        let original = db.family_cut();
        let mut directory = Families::default();
        directory.register_root(&db, None).unwrap();
        let copy = || Some(KeptCopy { id: [2; 16], token_key: [8; 32] });
        assert!(db.restore_with_copy(1, Timestamp(1), copy()).is_err());
        assert_eq!(db.family_cut(), original);
        let outcome = directory.restore(&mut db, original, copy()).unwrap();
        let child = outcome.copy.unwrap();
        assert!(outcome.marker.is_none());
        assert_eq!(db.family_cut(), original);
        assert_eq!(directory.epoch(), 2);
        assert_eq!(child.cut().basis.position(), 1);
        assert!(child.receipts.is_empty());
        assert!(child.named_global_history.is_empty());
        assert!(directory.restore(&mut db, original, copy()).is_err());
        assert_eq!(directory.epoch(), 2);
        assert!(matches!(directory.seal_successor(db.standalone_writer(), original, child.standalone_writer(), transition::TerminalRetention::NONE),
            Err(transition::SealError::WrongParent(None))));
        assert!(!db.is_terminal());
    }

    #[test]
    fn a_family_snapshot_preserves_succession_without_sealing_the_source() {
        let root = [1; 16];
        let child = [2; 16];
        let mut db = MemoryDatabase::create(root, [7; 32]);
        let mut directory = Families::default();
        directory.register_root(&db, None).unwrap();
        let next = directory.fork(&db, 0, KeptCopy { id: child, token_key: [8; 32] }, ForkShare::Continue).unwrap();
        assert!(directory.fork_members([&db]).is_err());
        directory.attach_fork(&next).unwrap();
        let (mut detached, mut copies) = directory.fork_members([&db, &next]).unwrap();
        let copy = &copies[&root];
        let closing = copy.family_cut();
        assert!(directory.seal_successor(copy.standalone_writer(), closing, copies[&child].standalone_writer(), transition::TerminalRetention::NONE).is_err());
        assert_eq!(detached.seal_successor(copy.standalone_writer(), closing, copies[&child].standalone_writer(), transition::TerminalRetention::NONE).unwrap(), db.cut());
        assert!(detached.restore(copies.get_mut(&root).unwrap(), closing, None).is_err());
        assert!(directory.restore(&mut db, closing, None).is_ok());
    }

    #[test]
    fn simultaneous_restore_and_birth_survive_capture_and_parent_retirement() {
        let (root, child, grandchild) = ([1; 16], [2; 16], [3; 16]);
        let mut directory = Families::default();
        directory.begin().unwrap().birth(root, None, 2).unwrap();
        let old = directory.epoch();
        let mut turn = directory.begin().unwrap();
        turn.observe(root, 3, 0).unwrap();
        turn.birth(child, Some(root), 3).unwrap();
        let intake = directory.epoch();
        directory.begin().unwrap().birth(grandchild, Some(child), 4).unwrap();
        assert!(directory.retire(child));
        let mut copy = Families::reopen(&directory.snapshot().unwrap()).unwrap();
        assert_eq!(copy.head_at(root, old), Some(2));
        assert_eq!(copy.head_at(root, intake), Some(3));
        assert_eq!(copy.head_at(grandchild, intake), None);
        assert!(copy.descends_from(grandchild, root));
        assert!(copy.descends_from(grandchild, child));
        assert!(copy.listed_under(grandchild, child));
        assert!(copy.listed_under(grandchild, root));
        assert!(copy.begin().unwrap().birth(child, Some(root), 4).is_err());
        copy.trim(root, 3).unwrap();
        assert_eq!(copy.head_at(root, old), None);
        assert_eq!(copy.head_at(root, intake), Some(3));
    }

    #[test]
    fn a_continuing_successor_becomes_the_family_root_after_predecessor_retirement() {
        let (root, replacement, branch) = ([1; 16], [2; 16], [3; 16]);
        let mut db = MemoryDatabase::create(root, [7; 32]);
        let mut directory = Families::default();
        directory.register_root(&db, None).unwrap();
        let next = directory.fork(&db, 0, KeptCopy { id: replacement, token_key: [8; 32] }, ForkShare::Continue).unwrap();
        let child = directory.fork(&db, 0, KeptCopy { id: branch, token_key: [9; 32] }, ForkShare::Branch(None)).unwrap();
        assert!(directory.is_family_root(root));
        assert!(!directory.is_family_root(replacement));
        assert!(!directory.is_family_root(branch));

        directory.attach_fork(&next).unwrap();
        directory.attach_fork(&child).unwrap();
        assert!(!directory.is_family_root(replacement));

        let grant = SubjectGrant::new(8, 8, 4).unwrap();
        assert!(directory.scanned_roster(replacement, grant, 1 << 20).is_err());
        assert!(directory.scanned_roster(branch, grant, 1 << 20).is_err());

        directory.drop_member(&mut db).unwrap();
        assert!(!directory.is_family_root(root));
        assert!(directory.is_family_root(replacement));
        assert!(!directory.is_family_root(branch));

        let (family_root, roster) = directory.scanned_roster(replacement, grant, 1 << 20).unwrap();
        assert_eq!(family_root, root);
        assert!(roster.values().any(|&id| id == replacement));
        assert!(roster.values().any(|&id| id == branch));
        assert!(directory.scanned_roster(branch, grant, 1 << 20).is_err());
    }
}
