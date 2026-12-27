//! Passive family directory. A caller holds one exclusive turn through a decision and
//! publishes the heads it changed together.

use std::{collections::{BTreeMap, BTreeSet, VecDeque}, time::Duration};

use bincode::Options;
use rtdb_value::{codec::{CanonicalCodec, image}, error::{Anomaly, IncorrectKind, Kind}, order_time::OrderTime, timestamp::Timestamp};

use std::sync::{Arc, Mutex, Weak};
use super::{ForkShare, LocalClock, MemoryDatabase, retention_step};
use transition::{FamilyCut, Retirement, StoredRetirement};
use super::family_step::{self, HeadEdit, TerminalHold};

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
}

type StoredFork = bool;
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

pub use rtdb_typed_engine::suspension::WriterMode;
pub(crate) use rtdb_typed_engine::suspension::WriterImage;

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
    roots: BTreeMap<Id, BTreeMap<u64, Id>>,
    // Every retired identity is permanently fenced. Only a born member
    // names a lineage and consumes a birth epoch.
    retired: BTreeMap<Id, Retirement>,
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
#[derive(Clone, Copy)]
enum Origin {
    Root { feed_key: Option<[u8; 32]> },
    Kept(FamilyCut),
    Fork { source: FamilyCut, kind: ForkKind, feed_key: Option<[u8; 32]> },
}

impl Origin {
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
            Self::Fork { kind, .. } => Some(kind == ForkKind::Continue),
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

    pub fn retired_birth(&self, id: Id) -> Option<Birth> { Some(self.retired.get(&id)?.birth) }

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

    pub fn birth(&self, id: Id) -> Option<u64> { Some(self.members.get(&id)?.born) }

    fn retired_root(&self, id: Id) -> Option<Id> { Some(self.retired.get(&id)?.root) }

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

    /// Keep a child's parent snapshot reachable after the parent retires.
    pub(super) fn retire(&mut self, id: Id) -> bool {
        let std::collections::btree_map::Entry::Occupied(slot) = self.members.entry(id) else { return false };
        let member = slot.remove();
        self.retired.insert(id, Retirement { root: member.root, birth: member.origin.birth() });
        self.leave_roster(&member);
        true
    }

    fn leave_roster(&mut self, member: &Member) {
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
        let born = retired.len();
        if !family_step::roster_fits(born as u64, members.len() as u64, epoch) { return Err(bad()); }
        let mut index = Self { epoch, ..Self::default() };
        for (id, stored) in retired { index.reopen_retired(id, stored).ok_or_else(bad)?; }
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
        let kind = if fork { ForkKind::Continue } else { ForkKind::WholeBranch };
        Some(Origin::Fork { source, kind, feed_key })
    }

    /// Whether every parent and ancestor that the directory names is one that it can account for.
    fn is_whole(&self) -> bool {
        self.retired.iter().all(|(&id, entry)| self.bore_retired(id, *entry))
            && self.members.values().all(|member| self.accounts_for(member))
    }

    /// Whether the parent that a retired birth names can have borne it.
    fn bore_retired(&self, id: Id, entry: Retirement) -> bool {
        entry.birth.parent_cut().is_none_or(|FamilyCut { database: parent, .. }| family_w30_step::bore(
            parent == id, self.root(parent).or_else(|| self.retired_root(parent)) == Some(entry.root),
        ))
    }

    /// Whether every ancestor of a live member is one that this directory knows, and each live one stands above it.
    fn accounts_for(&self, member: &Member) -> bool {
        member.ancestors.iter().all(|&id| family_w30_step::known_ancestor(
            self.members.contains_key(&id), self.retired_root(id) == Some(member.root),
        )) && member.ancestors.iter().filter_map(|id| self.members.get(id)).all(|parent| {
            family_step::live_ancestor(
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
                let prior = self.families.members.get(&parent).ok_or_else(|| invalid("Unknown family parent"))?;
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
    pub fn fork_with_birth(&self, id: Id, at: u64, token_key: [u8; 32], share: ForkShare) -> Result<Self, Anomaly> {
        self.require_detached_lifecycle()?;
        let mut family = self.erasures.lock().expect("memory erase ledger");
        self.fork_with_birth_locked(id, at, token_key, share, &mut family, None)
    }

    pub(super) fn fork_with_birth_locked(
        &self, id: Id, at: u64, token_key: [u8; 32], share: ForkShare, family: &mut super::purge::Family,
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
        state.time = Some(stamp);
        child.publish(position, state, super::Effects::default(), &super::ancestry::Step::Control);
        Ok(child)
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
    fn a_retirement_spends_one_birth_across_a_reopen() {
        let (root, child) = ([1; 16], [2; 16]);
        let mut directory = Families::default();
        directory.begin().unwrap().birth(root, None, 0).unwrap();
        let mut turn = directory.begin().unwrap();
        turn.birth(child, Some(root), 1).unwrap();
        assert!(turn.birth([3; 16], Some(root), 1).is_err());
        assert!(directory.retire(root));
        assert!(!directory.retire(root));
        let mut opened = Families::reopen(&directory.snapshot().unwrap()).unwrap();
        assert_eq!(opened.root(child), Some(root));
        assert!(opened.retire(child));
        assert_eq!(opened.epoch(), 2);
        let bad: Snapshot = (1, opened.retired.into_iter().map(|(id, entry)| (id, entry.store())).collect(), vec![], WriterMode::Standalone);
        assert!(Families::reopen(&bincode::serialize(&bad).unwrap()).is_err());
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
        assert!(!opened.matches_fork(&members[&child], prior, ForkShare::Branch, None).unwrap());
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
}
