//! One exclusive owner lends the engines for the duration of a transition.
//! The directory checks admission before issuing a turn. A failed descendant
//! resolution remains in the same erase ledger that masks it on every read.
use rtdb_value::error::public;
use std::{collections::{BTreeMap, BTreeSet}, sync::{Arc, MutexGuard}};

use rtdb_history::{basis::RestoreLink, disposal::{Custody, LocalRefusal, Statement}};
use rtdb_typed_engine::suspension::{Receipt, Standing};
use super::register::{WriterRegister, WritePermit};
use rtdb_value::{coord::{DatabaseId, LogCut, LogId, TimedCut, Version}, error::Anomaly, timestamp::Timestamp};

use super::{Birth, FamilySet, FamilyWriters, Registered, Standalone, ForkKind, ForkShare, Id, KeptCopy, LocalClock, MemoryDatabase, Origin, Turn, invalid};
use super::super::{family_step::{self, RestoreTarget, Settlement}, purge::Family};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod transition_step;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod transition_w30_step;

use transition_step::Control;
use transition_w30_step::{self as step, HoldState};

/// Genesis carries no stamp. A later selection binds the exact reading.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct FamilyCut {
    pub database: Id,
    pub position: u64,
    pub time: Option<Timestamp>,
}

impl FamilyCut {
    /// Local family rewinds always take one logical tick from the displaced
    /// head. The cap's reading belongs to the restored data, not this stamp.
    pub fn rewind_time(self) -> Option<Timestamp> {
        LocalClock::Logical.next_stamp(self.time)
    }

    fn agrees(self, other: Self) -> bool {
        family_step::same_family_cut(
            u128::from_be_bytes(self.database), self.position, self.time.map(|stamp| stamp.0),
            u128::from_be_bytes(other.database), other.position, other.time.map(|stamp| stamp.0),
        )
    }
}

/// A whole snapshot and the feed to publish with it.
pub struct ForkOrder {
    pub child: KeptCopy,
    pub feed_key: Option<[u8; 32]>,
}

/// The order is immutable. Its positive hold can lapse exactly once.
/// A standalone freeze has no successor and grants no right to fork.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Terminal {
    pub cut: TimedCut,
    pub route: TerminalRoute,
    pub(in crate::memory) expired: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TerminalRoute {
    Frozen,
    Successor { child: Id, retention: TerminalRetention },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TerminalRetention {
    opened: Timestamp,
    duration: std::time::Duration,
    until: Option<Timestamp>,
}

impl TerminalRetention {
    pub const NONE: Self = Self { opened: Timestamp::MIN, duration: std::time::Duration::ZERO, until: None };

    /// The caller supplies one clock reading and a tier cap. No caller
    /// provides a deadline or decides that a hold is still valid.
    pub fn new(opened: Timestamp, duration: std::time::Duration, max_micros: u64) -> Result<Self, Anomaly> {
        Ok(Self { opened, duration, until: super::retain_until(opened, duration, max_micros)? })
    }

    pub fn duration(self) -> std::time::Duration { self.duration }

    pub fn until(self) -> Option<Timestamp> { self.until }

    fn held(self, now: Timestamp) -> bool {
        family_step::terminal_held(self.until.map(|end| end.0), now.0)
    }
}

pub(in crate::memory) type StoredTerminal = (TimedCut, Option<(Timestamp, u128, bool, Id)>);

impl Terminal {
    pub fn retention(&self) -> Option<TerminalRetention> {
        match &self.route {
            TerminalRoute::Frozen => None,
            TerminalRoute::Successor { retention, .. } | TerminalRoute::Split { retention, .. } => Some(*retention),
        }
    }

    pub(in crate::memory) fn observe(&mut self, now: Timestamp) -> TerminalAccess {
        let hold = self.retention();
        let state = step::hold_state(
            hold.is_some(), self.expired, hold.is_some_and(|hold| hold.until().is_some()), hold.is_some_and(|hold| hold.held(now)),
        );
        if step::ends_hold(state) { self.expired = true; }
        TerminalAccess { position: self.cut.basis.position(), state }
    }

    pub(in crate::memory) fn store(&self) -> StoredTerminal {
        let terms = match &self.route {
            TerminalRoute::Frozen => None,
            TerminalRoute::Successor { child, retention } =>
                Some((retention.opened, retention.duration.as_nanos(), self.expired, *child)),
        };
        (self.cut, terms)
    }

    pub(in crate::memory) fn load(id: Id, (cut, terms): StoredTerminal) -> Result<Self, Anomaly> {
        use crate::memory::snapshot::invalid;
        if cut.basis.database_id() != id { return Err(invalid()); }
        let Some((opened, nanos, expired, child)) = terms else {
            return Ok(Self { cut, route: TerminalRoute::Frozen, expired: false });
        };
        let (seconds, rest) = step::duration_parts(nanos).ok_or_else(invalid)?;
        let retention = TerminalRetention::new(opened, std::time::Duration::new(seconds, rest), u64::MAX).map_err(|_| invalid())?;
        if child == id || child == [0; 16] { return Err(invalid()); }
        let route = TerminalRoute::Successor { child, retention };
        if !step::lapse_stands(expired, retention.until().is_some()) { return Err(invalid()); }
        Ok(Self { cut, route, expired })
    }

}

/// A decision under the erase ledger lock. Publish a new expiry with the
/// family even when the operation that observed it is refused.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TerminalAccess {
    position: u64,
    state: HoldState,
}

impl TerminalAccess {
    pub fn newly_expired(self) -> bool { step::ends_hold(self.state) }
    pub fn readable(self) -> bool { step::is_readable(self.state) }
    pub fn admits(self, position: u64) -> bool { step::admits_read(self.state, position, self.position) }
    pub fn forkable(self) -> bool { step::is_forkable(self.state) }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ForkCut {
    Open,
    HoldEnded,
    PastSeal,
    Undone(RestoreLink),
    Retired,
    Future,
}

impl MemoryDatabase {
    pub fn restore_history(&self) -> impl DoubleEndedIterator<Item = RestoreLink> + '_ {
        self.restores.iter().copied()
    }

    pub fn inherited_restore(&self) -> Option<RestoreLink> {
        let marker = self.birth.reported?;
        self.inherited_restores.as_ref()?.iter().rev().find(|link| link.marker == marker).copied()
    }

    pub fn birth_position(&self) -> u64 { self.birth.cut }

    /// The first frame of the local log, if it has been published.
    pub fn first_frame_position(&self) -> Option<u64> {
        self.birth.first().filter(|&at| at <= self.head)
    }

    pub(in crate::memory) fn reported_through(&self, cut: u64, root: u64) -> Option<Version> {
        self.restore_history().rev().find(|link| {
            transition_step::marked_by(link.marker.0, root) && link.span().reaches(cut)
        }).map(|link| link.marker).or(self.birth.reported)
    }

    pub(in crate::memory) fn inherited_through(&self, at: u64) -> Vec<RestoreLink> {
        self.inherited_restores.iter().flat_map(|links| links.iter().copied())
            .chain(self.restore_history()).take_while(|link| transition_step::marked_by(link.marker.0, at)).collect()
    }

    pub fn terminal_cut(&self) -> Option<TimedCut> {
        self.erasures.lock().expect("memory erase ledger").terminal(DatabaseId(self.id))
    }

    pub fn is_terminal(&self) -> bool { self.terminal_cut().is_some() }

    pub fn terminal(&self) -> Option<Terminal> {
        self.erasures.lock().expect("memory erase ledger").seal_record(DatabaseId(self.id)).cloned()
    }

    pub fn observe_terminal(&self, now: Timestamp) -> Option<TerminalAccess> {
        self.erasures.lock().expect("memory erase ledger").observe_terminal(DatabaseId(self.id), now)
    }

    pub fn fork_cut(&self, at: u64, now: Timestamp) -> ForkCut {
        use family_step::ForkAccess;
        use rtdb_history::basis::Selection;
        let terminal = self.observe_terminal(now);
        let held = terminal.is_some_and(TerminalAccess::forkable);
        match family_step::fork_access(at, terminal.map(|seal| seal.position), held) {
            ForkAccess::HoldEnded => ForkCut::HoldEnded,
            ForkAccess::PastSeal => ForkCut::PastSeal,
            ForkAccess::Open => match self.basis_selection(at) {
                Selection::Undone(link) => ForkCut::Undone(link),
                Selection::Retired => ForkCut::Retired,
                Selection::Ahead => ForkCut::Future,
                Selection::Admitted => ForkCut::Open,
            },
        }
    }

    pub fn undone_by(&self, position: u64) -> Option<RestoreLink> {
        use rtdb_history::basis::Selection;
        match self.basis_selection(position) {
            Selection::Undone(link) => Some(link),
            Selection::Admitted | Selection::Ahead | Selection::Retired => None,
        }
    }

    pub fn family_cut(&self) -> FamilyCut {
        FamilyCut { database: self.id, position: self.head, time: self.state.time }
    }

    /// The caller can acquire suspension authority for a rewind before handing
    /// over the writer. Execution re-evaluates this verdict under that borrow.
    pub fn restore_target(&self, selected: FamilyCut) -> RestoreTarget {
        let cap = selected.position;
        let undone = self.undone_by(cap).is_some();
        let stored = self.history.get(&cap).map(|entry| entry.state.time.map(|time| time.0));
        let same = transition_step::same_reading(stored, selected.time.map(|time| time.0));
        family_step::restore_target(selected.database == self.id, cap, self.head, self.retention.floor, undone, same)
    }
}

pub struct FamilyRestore {
    /// The exact head under the exclusive borrow immediately before restoring.
    /// Retain it with the decision, even if a suspension named an older cut.
    pub source: FamilyCut,
    /// Absent for an unchanged parent even if a copy was requested.
    pub marker: Option<TimedCut>,
    pub copy: Option<MemoryDatabase>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Retirement {
    pub(crate) root: Id,
    pub(crate) birth: Birth,
}

pub(super) type StoredRetirement = (Id, super::StoredOrigin<()>);

impl Retirement {
    pub(super) fn store(self) -> StoredRetirement { (self.root, self.birth.stored()) }

    pub(super) fn load(id: Id, (root, birth): StoredRetirement) -> Option<Self> {
        Some(Self { root, birth: Birth::reopen(id, root, birth)? })
    }
}

impl<A: FamilyWriters> FamilySet<A> {
    pub(super) fn require_published(&self, id: Id) -> Result<(), Anomaly> {
        if !self.published(id) { return Err(Anomaly::gone("No published family route")); }
        Ok(())
    }

    pub(crate) fn check_member(&self, db: &MemoryDatabase) -> Result<(), Anomaly> {
        self.check_owner(db)?;
        if !transition_step::holds_head(self.head_at(db.id, self.epoch), db.head) {
            return Err(invalid("The family directory does not hold this head"));
        }
        Ok(())
    }

    pub(super) fn check_child(&self, id: Id) -> Result<(), Anomaly> {
        if !self.fresh(id) {
            return Err(invalid("Reused family member"));
        }
        Ok(())
    }

    /// One independent root, including a directory reopened from its journal.
    pub fn register_root(&mut self, root: &MemoryDatabase, feed_key: Option<[u8; 32]>) -> Result<(), Anomaly> {
        root.require_live()?;
        self.check_child(root.id)?;
        if !root.erasures.lock().expect("memory erase ledger").is_root(DatabaseId(root.id)) {
            return Err(invalid("A child cannot be registered as a new root"));
        }
        self.begin()?.register(root, Origin::Root { feed_key })
    }

    fn drop_published(&mut self, db: &mut MemoryDatabase) -> Result<(), Anomaly> {
        self.require_published(db.id)?;
        self.check_member(db)?;
        if !self.retire(db.id) { return Err(invalid("Unknown database to retire")); }
        db.clear_member();
        Ok(())
    }

    /// Reserve capacity before an expiry or control operation can publish.
    /// Even a lost reply must record any change. An empty page or a refused
    /// control consumes no epoch. The host must keep the same engine installed.
    fn controlled<T: FamilyMember, R>(
        &mut self, member: &mut T, apply: impl FnOnce(&mut T) -> R,
    ) -> Result<R, Anomaly> {
        let db = member.view();
        self.require_published(db.id)?;
        self.check_member(db)?;
        self.check_turn()?;
        let (id, before) = (db.id, db.head);
        let reply = apply(member);
        let db = member.view();
        self.check_owner(db)?;
        match transition_step::after_control(db.id == id, before, db.head) {
            Control::Reject => return Err(invalid("Control changed the database identity")),
            Control::Observe => self.begin()?.observe(id, db.head, db.retention.floor)?,
            Control::Trim => self.trim(id, db.retention.floor)?,
        }
        Ok(reply)
    }

    fn publish_fork(
        &mut self, parent: &MemoryDatabase, at: u64, order: ForkOrder, share: ForkShare, now: Option<Timestamp>,
    ) -> Result<MemoryDatabase, Anomaly> {
        let ForkOrder { child, feed_key } = order;
        self.require_published(parent.id)?;
        self.check_member(parent)?;
        self.check_child(child.id)?;
        self.check_turn()?;
        let kind = ForkKind::of(share, &child.token_key)?;
        let source = FamilyCut { database: parent.id, position: at, time: parent.retained(at)?.time };
        let db = {
            let mut family = parent.erasures.lock().expect("memory erase ledger");
            parent.fork_with_birth_locked(child.id, at, child.token_key, share, &mut family, now)?
        };
        self.begin()?.register(&db, Origin::Fork { source, kind, feed_key })?;
        Ok(db)
    }

    /// The stamp of the rewind, or none for a selection that leaves the head where it is.
    fn rewind_stamp(target: RestoreTarget, source: FamilyCut) -> Result<Option<Timestamp>, Anomaly> {
        match target {
            RestoreTarget::Invalid => Err(invalid("Restore selection changed")),
            RestoreTarget::Retired => Err(Anomaly::from_code(
                public::CUT_RETIRED.code(), "Retired restore cut",
            )),
            RestoreTarget::Exhausted => Err(invalid("Restore position exhausted")),
            RestoreTarget::Unchanged => Ok(None),
            RestoreTarget::Rewind(_) => source.rewind_time().map(Some).ok_or_else(|| invalid("Restore time exhausted")),
        }
    }

    /// A head-only selection consumes no position, clock interval or intake epoch.
    /// A retained copy uses the same turn as a rewind, and is born at the old head.
    fn restore_turn<W>(
        &mut self, db: &mut MemoryDatabase, selected: FamilyCut, keep: Option<KeptCopy>,
        successor: impl FnOnce() -> Result<W, Anomaly>,
    ) -> Result<(FamilyRestore, Option<W>), Anomaly> {
        self.require_published(db.id)?;
        self.check_member(db)?;
        let source = db.family_cut();
        let time = Self::rewind_stamp(db.restore_target(selected), source)?;
        if let Some(copy) = &keep { self.check_child(copy.id)?; }
        let changed = transition_step::takes_turn(time.is_some(), keep.is_some());
        if changed { self.check_turn()?; }
        let next = time.map(|_| successor()).transpose()?;
        let (cut, copy) = db.restore_member(selected.position, transition_step::named_or(time, Timestamp::MIN), keep)?;
        if changed {
            // Membership, capacity and prior head were checked under the same exclusive borrow.
            let mut turn = self.begin()?;
            turn.observe(db.id, db.head, db.retention.floor)?;
            if let Some(child) = &copy { turn.register(child, Origin::Kept(source))?; }
        }
        Ok((FamilyRestore { source, marker: transition_step::restore_marker(time.is_some(), cut), copy }, next))
    }
}

impl FamilySet<Standalone> {
    pub fn control<T: FamilyMember, R>(
        &mut self, member: &mut T, apply: impl FnOnce(&mut T) -> R,
    ) -> Result<R, Anomaly> {
        self.controlled(member, apply)
    }

    /// Publishes a complete snapshot in one directory turn.
    pub fn fork(
        &mut self, parent: &MemoryDatabase, at: u64, child: KeptCopy, share: ForkShare,
    ) -> Result<MemoryDatabase, Anomaly> {
        let order = ForkOrder { child, feed_key: None };
        self.publish_fork(parent, at, order, share, None)
    }

    pub fn fork_at_time(
        &mut self, parent: &MemoryDatabase, at: u64, order: ForkOrder, share: ForkShare, now: Timestamp,
    ) -> Result<MemoryDatabase, Anomaly> {
        self.publish_fork(parent, at, order, share, Some(now))
    }

    /// Retire the intake identity and release the ledger's history lease together.
    pub fn drop_member(&mut self, db: &mut MemoryDatabase) -> Result<(), Anomaly> {
        self.drop_published(db)
    }

    pub fn restore(
        &mut self, db: &mut MemoryDatabase, selected: FamilyCut, keep: Option<KeptCopy>,
    ) -> Result<FamilyRestore, Anomaly> {
        self.restore_turn(db, selected, keep, || Ok(())).map(|(restore, _)| restore)
    }
}

/// A host supplies access to a family member and projects its own custody annotations.
pub trait FamilyMember {
    fn view(&self) -> &MemoryDatabase;
    /// Persist the clock reading of a stationary retry through the storage protocol.
    /// No stamp, receipt or head may be issued by this operation.
    fn witness(&mut self, lower: rtdb_domain::lapse::WitnessedLower) -> Result<(), Anomaly>;
    /// Only members committed by the family directory admit direct mutation.
    /// A separately journaled root supplies a view and persists its own turns.
    fn family_database(&mut self) -> Result<&mut MemoryDatabase, Anomaly>;
    /// A purge can retire evidence in a different member from the caller.
    fn record_collection(&mut self);
}

impl FamilyMember for MemoryDatabase {
    fn view(&self) -> &MemoryDatabase { self }
    fn witness(&mut self, lower: rtdb_domain::lapse::WitnessedLower) -> Result<(), Anomaly> {
        self.witness_time(lower.as_timestamp());
        self.reclaim_expired_receipts();
        Ok(())
    }
    fn family_database(&mut self) -> Result<&mut MemoryDatabase, Anomaly> { Ok(self) }
    fn record_collection(&mut self) {}
}

#[derive(Default, Debug)]
pub struct SettlementReport {
    pub resolved: Vec<TimedCut>,
    /// The issuer's decision stands. Each failure leaves this member owing a purge.
    pub deferred: Vec<(Id, Anomaly)>,
}

impl MemoryDatabase {
    fn resolve_owed(&mut self) -> Result<Option<TimedCut>, Anomaly> {
        let ledger = Arc::clone(&self.erasures);
        let mut family = ledger.lock().expect("memory erase ledger");
        let pending = family.latest_pending(DatabaseId(self.id));
        let stamp = match family_step::settlement_time(pending.map(|at| at.0), self.state.time.map(|at| at.0)) {
            Settlement::Idle => return Ok(None),
            Settlement::Exhausted => return Err(invalid("Linked purge time exhausted")),
            Settlement::At(at) => Timestamp(at),
        };
        self.settle_inherited(&mut family, stamp)?;
        Ok(Some(self.cut()))
    }

    pub fn has_pending_settlement(&self) -> bool {
        self.erasures.lock().expect("memory erase ledger").has_pending_members()
    }
}

impl<A: FamilyWriters> Turn<'_, A> {
    /// Re-drive from the live ledger even after a redacted answer, a lost reply,
    /// or the retirement of an issuer. A failed member cannot block its siblings.
    pub fn settle<K: Ord + From<Id>, T: FamilyMember>(
        &mut self, participant: Id, members: &mut BTreeMap<K, T>,
    ) -> Result<SettlementReport, Anomaly> {
        let member = members.get(&K::from(participant)).ok_or_else(|| invalid("Unknown participant"))?.view();
        if member.id != participant { return Err(invalid("Wrong participant")); }
        self.families.check_owner(member)?;
        self.observe(participant, member.head, member.retention.floor)?;
        let ledger = Arc::clone(&member.erasures);
        let pending = ledger.lock().expect("memory erase ledger").pending_members();
        let mut report = SettlementReport::default();
        for id in pending {
            let result = (|| {
                let owner = members.get_mut(&K::from(id)).ok_or_else(|| invalid("Missing purge member"))?;
                let db = owner.family_database()?;
                if !transition_step::owes_here(db.id == id, Arc::ptr_eq(&ledger, &db.erasures)) {
                    return Err(invalid("Wrong purge member"));
                }
                self.families.check_member(db)?;
                if let Some(cut) = db.resolve_owed()? {
                    self.observe(id, db.head, db.retention.floor)?;
                    self.families.check_member(db)?;
                    report.resolved.push(cut);
                }
                Ok(())
            })();
            if let Err(reason) = result { report.deferred.push((id, reason)); }
        }
        Ok(report)
    }
}

/// The database identity belongs to the writer binding, even while the
/// register is serving and has no fence receipt to inspect.
pub trait MemberWriter: rtdb_typed_engine::suspension::Writer {
    fn database(self) -> [u8; 16];
}

/// Borrow the authoritative register and engine for one destructive order.
/// The embedding authenticates the order and lends its actual register under
/// the same exclusive turn it uses to publish the family and host receipts.
pub struct LifecycleWriter<'a, W, S, R> {
    database: &'a mut MemoryDatabase,
    standing: &'a mut WriterRegister<W, S, R>,
}

impl<'a, W: MemberWriter, S, R> LifecycleWriter<'a, W, S, R> {
    pub fn from_standing(
        database: &'a mut MemoryDatabase, standing: &'a mut WriterRegister<W, S, R>, expected: W,
    ) -> Result<Self, Anomaly> {
        standing.require(database, expected)?;
        Ok(Self { database, standing })
    }
}

/// The installation supplies the target's creation custody and authenticated
/// disposal statement. An order may also bind an explicit suspension position
/// even for a parent end or target exemption.
pub struct DropOrder {
    pub custody: Custody,
    pub statement: Statement<uuid::Uuid>,
    pub fence: Option<Version>,
}

impl FamilySet<Registered> {
    pub fn control_registered<T: FamilyMember, R>(
        &mut self, permit: WritePermit, member: &mut T, apply: impl FnOnce(&mut T) -> R,
    ) -> Result<R, Anomaly> {
        let _grant = permit.control(member.view())?;
        self.controlled(member, apply)
    }

    /// A suspended writer cannot create a new branch.
    pub fn fork_registered<S>(
        &mut self, parent: SealWriter<'_, Registered, &S>, at: u64,
        order: ForkOrder, share: ForkShare, now: Timestamp,
    ) -> Result<MemoryDatabase, Anomaly> {
        parent.require_opening()?;
        if parent.suspended.is_some() { return Err(invalid("The fork parent is suspended")); }
        self.publish_fork(parent.database, at, order, share, Some(now))
    }

    /// Only a rewind replaces the writer. Compare the host's whole custody
    /// witness to the held receipt. An erase may have advanced the head since
    /// suspension, so the suspension cut need not be the current head.
    pub fn restore_registered<W: MemberWriter, S: Receipt, R: Receipt>(
        &mut self, writer: LifecycleWriter<'_, W, S, R>, covers: impl FnOnce(&S) -> bool,
        selected: FamilyCut, keep: Option<KeptCopy>,
    ) -> Result<FamilyRestore, Anomaly> {
        let LifecycleWriter { database, standing } = writer;
        let held = standing.held().ok_or_else(|| invalid("Restore requires a suspended writer"))?;
        if !covers(held) { return Err(invalid("Restore no longer holds the suspension custody examined")); }
        let current = standing.writer();
        let (restored, successor) = self.restore_turn(database, selected, keep, || {
            let next = standing.successor().map_err(|_| invalid("The writer epoch is exhausted"))?;
            if !step::succeeds(next.database() == current.database(), current.epoch(), next.epoch()) {
                return Err(invalid("Invalid restore successor"));
            }
            let value = Standing::<W, S, R>::serving(next);
            let stamp = value.stamp().map_err(|_| invalid("Invalid successor receipt"))?;
            Ok((value, stamp))
        })?;
        if let Some((value, stamp)) = successor { standing.install(database, value, stamp); }
        Ok(restored)
    }

    /// Check the disposal evidence against this directory and the live
    /// register, including the custody-specific exceptions to a fenced read.
    pub fn drop_registered<W: MemberWriter, S, R>(
        &mut self, writer: LifecycleWriter<'_, W, S, R>, order: DropOrder, position: fn(&S) -> Version,
    ) -> Result<(), Anomaly> {
        let LifecycleWriter { database, standing } = writer;
        let DropOrder { custody, statement, fence } = order;
        statement.require_dropped(uuid::Uuid::from_bytes(database.id))?;
        if statement.listed != statement.dropped { return Err(invalid("Local families have no loss successors")); }
        let held = standing.held().map(position);
        if !step::fence_stands(fence.map(|at| at.0), held.map(|at| at.0)) {
            return Err(invalid("The drop statement was not made over the suspension that stands"));
        }
        let parent = self.parent_cut(database.id).map(|cut| uuid::Uuid::from_bytes(cut.database));
        statement.check_local_head(custody, parent, held).map_err(|reason| invalid(match reason {
            LocalRefusal::Custody => "Managed data requires its owner's statement before drop",
            LocalRefusal::Restore => "Local families have no hidden restore",
            LocalRefusal::Fence => "The drop statement does not name the fence of the suspension",
            LocalRefusal::Parent => "The drop statement names a database that is not the branch's parent",
        }))?;
        self.drop_published(database)
    }
}

/// An exclusive family owner lends the live member and writer together.
/// The authority parameter must match the directory, even when both
/// supplied writers agree with one another.
pub struct SealWriter<'a, A: FamilyWriters, F> {
    authority: std::marker::PhantomData<A>,
    database: &'a MemoryDatabase,
    suspended: Option<F>,
    // Shared engine borrows prevent a register transition, but a directory
    // can be dropped and rebound between construction and consumption.
    opening: Option<std::sync::Weak<()>>,
}

impl<A: FamilyWriters, F> SealWriter<'_, A, F> {
    fn require_opening(&self) -> Result<(), Anomaly> {
        if let Some(lease) = &self.opening
            && (lease.upgrade().is_none() || !self.database.publication.membership().ptr_eq(lease))
        {
            return Err(invalid("Seal writer belongs to a previous opening"));
        }
        Ok(())
    }
}

impl MemoryDatabase {
    /// This loan can only be used by a standalone directory.
    pub fn standalone_writer(&self) -> SealWriter<'_, Standalone, std::convert::Infallible> {
        SealWriter { database: self, suspended: None, opening: None, authority: std::marker::PhantomData }
    }
}

impl<'a, S> SealWriter<'a, Registered, &'a S> {
    /// Reject a swapped register before borrowing either its active status
    /// or its fence. Hold both borrows through the seal decision.
    pub fn from_standing<W: MemberWriter, R>(
        database: &'a MemoryDatabase, standing: &'a WriterRegister<W, S, R>, expected: W,
    ) -> Result<Self, Anomaly> {
        standing.require(database, expected)?;
        Ok(Self { database, suspended: standing.held(), opening: Some(database.publication.membership()), authority: std::marker::PhantomData })
    }
}

#[derive(Debug)]
pub enum SealError<F = std::convert::Infallible> {
    Suspended(F),
    HeadMoved(FamilyCut),
    /// Reveal a fork source only if it belongs to the requested parent.
    WrongParent(Option<FamilyCut>),
    ChildAdvanced,
    NotReserved(Id),
    WrongCut(Id),
    WrongFilter(Id),
    Database(Anomaly),
}

impl<F> From<Anomaly> for SealError<F> {
    fn from(error: Anomaly) -> Self { Self::Database(error) }
}

impl ForkKind {
    fn of(share: ForkShare, token_key: &[u8; 32]) -> Result<Self, Anomaly> {
        Ok(match share {
            ForkShare::Continue => Self::Continue,
            ForkShare::Branch => Self::WholeBranch,
        })
    }
}

impl<A: FamilyWriters> FamilySet<A> {
    fn fork_kind(&self, id: Id) -> Option<ForkKind> {
        match self.members.get(&id)?.origin {
            Origin::Fork { kind, .. } => Some(kind),
            Origin::Root { .. } | Origin::Kept(_) => None,
        }
    }

    pub fn fork_source(&self, child: Id) -> Option<FamilyCut> {
        match self.members.get(&child)?.origin {
            Origin::Root { .. } | Origin::Kept(_) => None,
            Origin::Fork { source, .. } => Some(source),
        }
    }

    /// Only the root's original birth can answer Create, including after Drop.
    pub fn matches_creation(&self, id: Id, feed_key: Option<[u8; 32]>) -> bool {
        let birth = self.live_birth(id).or_else(|| self.retired_birth(id));
        birth == Some(Birth::Root { feed_key })
    }

    /// Expiry, discard and Drop forget the selection but preserve the exact birth.
    pub fn matches_retired_fork(&self, id: Id, source: FamilyCut, feed_key: Option<[u8; 32]>) -> bool {
        self.retired_birth(id) == Some(Birth::Fork { source, feed_key })
    }

    /// Check a retained host order without trusting it as evidence of birth.
    pub fn matches_fork(
        &self, child: &MemoryDatabase, source: FamilyCut, share: ForkShare, feed_key: Option<[u8; 32]>,
    ) -> Result<bool, Anomaly> {
        self.check_member(child)?;
        let Some(actual) = self.fork_source(child.id) else { return Ok(false) };
        Ok(actual.agrees(source) && self.fork_kind(child.id) == Some(ForkKind::of(share, &child.key)?)
            && self.feed_key(child.id) == feed_key)
    }

    /// Take the ledger of a parent that is published, live and neither sealed nor suspended.
    fn open_seal<'a, F>(&self, writer: SealWriter<'a, A, F>) -> Result<(&'a MemoryDatabase, MutexGuard<'a, Family>), SealError<F>> {
        writer.require_opening()?;
        let SealWriter { database: parent, suspended, .. } = writer;
        self.require_published(parent.id)?;
        self.check_member(parent)?;
        let family = parent.erasures.lock().expect("memory erase ledger");
        if !family.open(DatabaseId(parent.id)) { return Err(Anomaly::gone("The memory database is sealed").into()); }
        if let Some(fence) = suspended { return Err(SealError::Suspended(fence)); }
        Ok((parent, family))
    }

    fn check_candidate<F>(&self, candidate: Option<&SealWriter<'_, A, F>>) -> Result<(), Anomaly> {
        let Some(writer) = candidate else { return Ok(()) };
        writer.require_opening()?;
        self.check_member(writer.database)
    }

    /// The cut at which the child left this parent, and nothing of any other parent.
    fn source_from(&self, parent: Id, child: Option<&MemoryDatabase>) -> Option<FamilyCut> {
        child.and_then(|db| self.fork_source(db.id)).filter(|cut| cut.database == parent)
    }

    fn descends(&self, family: &Family, parent: &MemoryDatabase, expected: FamilyCut, child: &MemoryDatabase) -> bool {
        step::is_direct(
            self.root(child.id) == self.root(parent.id),
            self.source_from(parent.id, Some(child)).is_some_and(|cut| cut.agrees(expected)),
            family.live_child_of(DatabaseId(child.id), DatabaseId(parent.id), Version(parent.head)),
            family.terminal(DatabaseId(child.id)).is_some(),
        )
    }

    fn judge_successor(
        &self, family: &Family, parent: &MemoryDatabase, expected: FamilyCut, child: Option<&MemoryDatabase>, suspended: bool,
    ) -> family_step::Seal {
        let kind = child.and_then(|db| self.fork_kind(db.id));
        family_step::seal(
            expected.agrees(parent.family_cut()), child.is_some_and(|db| self.descends(family, parent, expected, db)),
            child.is_some_and(|db| self.published(db.id)), matches!(kind, Some(ForkKind::WholeBranch | ForkKind::Continue)),
            suspended, child.is_some_and(|db| db.first_frame_position() == Some(db.head)),
        )
    }

    /// The directory owns the transition. Borrow both live members so that
    /// a stale copy, an advanced child or a restore copy cannot stand in for
    /// the attached birth. Only the shared ledger changes at the seal.
    /// Pass a lookup miss through to preserve the priority of a moved head.
    /// Hosts with a suspension register lend both writers through
    /// [`SealWriter::from_standing`] so a refusal carries the applicable fence.
    pub fn seal_successor<'a, F>(
        &mut self, parent: SealWriter<'a, A, F>, expected: FamilyCut,
        child: impl Into<Option<SealWriter<'a, A, F>>>, retention: TerminalRetention,
    ) -> Result<TimedCut, SealError<F>> {
        let (parent, mut family) = self.open_seal(parent)?;
        let candidate = child.into();
        let head = parent.family_cut();
        if expected.agrees(head) { self.check_candidate(candidate.as_ref())?; }
        let child = candidate.as_ref().map(|writer| writer.database);
        let child_fence = candidate.and_then(|writer| writer.suspended);
        match self.judge_successor(&family, parent, expected, child, child_fence.is_some()) {
            family_step::Seal::HeadMoved => Err(SealError::HeadMoved(head)),
            family_step::Seal::WrongParent => Err(SealError::WrongParent(self.source_from(parent.id, child))),
            family_step::Seal::ChildSuspended => Err(SealError::Suspended(
                child_fence.ok_or_else(|| invalid("Missing successor suspension"))?,
            )),
            family_step::Seal::ChildAdvanced => Err(SealError::ChildAdvanced),
            family_step::Seal::Admit => {
                let route = TerminalRoute::Successor { child: child.ok_or(SealError::WrongParent(None))?.id, retention };
                Ok(family.seal(DatabaseId(parent.id), Terminal { cut: parent.cut(), expired: false, route }))
            }
        }
    }

}
