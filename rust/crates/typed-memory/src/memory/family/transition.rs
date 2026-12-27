//! One exclusive owner lends the engines for the duration of a transition.
//! The directory checks admission before issuing a turn. A failed descendant
//! resolution remains in the same erase ledger that masks it on every read.
use std::{collections::{BTreeMap, BTreeSet}, sync::{Arc, MutexGuard}};

use rtdb_history::{
    basis::RestoreLink,
    disposal::{Custody, LocalRefusal, Statement},
    fence_evidence::{ForkClaim, ForkDisposition, ForkSource},
    lineage::{fork_filter_digest, fork_filter_salt},
};
use rtdb_typed::suspension::{Receipt, Standing};
use super::register::{WriterRegister, WritePermit};
use rtdb_value::{coord::{DatabaseId, LogCut, LogId, TimedCut, Version}, error::Anomaly, timestamp::Timestamp};

use super::{Birth, FamilySet, FamilyWriters, Registered, Standalone, ForkAdmission, ForkKind, ForkShare, Id, KeptCopy, LocalClock, MemberRoute, MemoryDatabase, Origin, Turn, invalid};
use super::super::{family_step::{self, RestoreTarget, Settlement, SplitChild}, purge::Family};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod transition_step;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod transition_w30_step;

use transition_step::{BornDiscard, Control, UnbornSlot};
use transition_w30_step::{self as step, HoldState, ReplaySlot};
pub(super) use transition_step::key_conflict;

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

/// A reservation binds the child and its feed at the same instant.
/// Attachment consumes only the preparation.
pub struct ForkOrder {
    pub child: KeptCopy,
    pub feed_key: Option<[u8; 32]>,
    pub preparation: super::Preparation,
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
    Split { source: Option<FamilyCut>, children: Vec<SplitTarget>, retention: TerminalRetention },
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

type StoredSource = (Id, u64, Option<Timestamp>);
type StoredTargets = Vec<(Id, Option<[u8; 32]>)>;
pub(in crate::memory) type StoredTerminal = (TimedCut, Option<(Timestamp, u128, bool, Option<StoredSource>, StoredTargets)>);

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
                Some((retention.opened, retention.duration.as_nanos(), self.expired, None, vec![(*child, None)])),
            TerminalRoute::Split { source, children, retention } => Some((
                retention.opened, retention.duration.as_nanos(), self.expired,
                source.map(|cut| (cut.database, cut.position, cut.time)),
                children.iter().map(|target| (target.child, Some(target.filter))).collect(),
            )),
        };
        (self.cut, terms)
    }

    pub(in crate::memory) fn load(id: Id, (cut, terms): StoredTerminal) -> Result<Self, Anomaly> {
        use crate::memory::snapshot::invalid;
        if cut.basis.database_id() != id { return Err(invalid()); }
        let Some((opened, nanos, expired, source, targets)) = terms else {
            return Ok(Self { cut, route: TerminalRoute::Frozen, expired: false });
        };
        let (seconds, rest) = step::duration_parts(nanos).ok_or_else(invalid)?;
        let retention = TerminalRetention::new(opened, std::time::Duration::new(seconds, rest), u64::MAX).map_err(|_| invalid())?;
        if !Self::names_targets(id, &targets) { return Err(invalid()); }
        let route = Self::load_route(cut, source, targets, retention)?;
        if !step::lapse_stands(expired, retention.until().is_some()) { return Err(invalid()); }
        Ok(Self { cut, route, expired })
    }

    /// Whether each target is a database of its own, other than the sealed one.
    fn names_targets(id: Id, targets: &[(Id, Option<[u8; 32]>)]) -> bool {
        let mut seen = BTreeSet::new();
        targets.iter().all(|(child, _)| transition_step::splits_into(child, *child == id, seen.insert(*child)))
    }

    /// One target without a filter or a source is a successor. Any other shape is a split.
    fn load_route(
        cut: TimedCut, source: Option<StoredSource>, targets: StoredTargets, retention: TerminalRetention,
    ) -> Result<TerminalRoute, Anomaly> {
        use crate::memory::snapshot::invalid;
        if let (None, [(child, None)]) = (source, targets.as_slice()) {
            return Ok(TerminalRoute::Successor { child: *child, retention });
        }
        let source = source.map(|(database, position, time)| FamilyCut { database, position, time });
        let position = cut.basis.position();
        if !family_step::split_shape(source.is_some(), targets.len(), position, position > 0,
            source.map_or(position, |s| s.position), source.is_none_or(|s| s.time.is_some())) {
            return Err(invalid());
        }
        let children = targets.into_iter().map(|(child, filter)| Ok(SplitTarget {
            child, filter: filter.ok_or_else(invalid)?,
        })).collect::<Result<Vec<_>, Anomaly>>()?;
        Ok(TerminalRoute::Split { source, children, retention })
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

/// A discarded local birth retains its control coordinates but never
/// the filter or its digest. The first frame can follow a sparse gap.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ControlBirth {
    pub source: FamilyCut,
    pub first_frame: u64,
    pub end: u64,
    pub filtered: bool,
    began_millis: i64,
}

impl ControlBirth {
    /// The window of the preparation that this birth answers, if its frames and its clock can be of one birth.
    fn window(self, key: Option<[u8; 32]>) -> Option<rtdb_value::lapse::ForkWindow> {
        let began_millis = self.began_millis;
        let frames = step::frames_stand(self.source.position, self.source.time.is_some(), self.first_frame, self.end);
        (frames && super::Preparation { key, began_millis }.valid())
            .then_some(rtdb_value::lapse::ForkWindow::Prepared { began_millis })
    }
}

fn claim_parent(claim: ForkClaim) -> FamilyCut {
    FamilyCut {
        database: claim.source.parent, position: claim.source.cut.position,
        time: claim.source.cut.time_micros.map(Timestamp),
    }
}

fn matches_live(claim: ForkClaim, directory: &FamilySet<impl FamilyWriters>, id: Id) -> bool {
    step::claims_birth(
        directory.fork_source(id) == Some(claim_parent(claim)),
        directory.feed_key(id) == claim.feed_key,
        directory.filter_digest(id).is_some() == claim.source.filtered,
    )
}

type VacantTarget = (ForkSource, Option<[u8; 32]>);

/// The native retirement is the only replay authority. No timer evidence
/// means an explicit discard. No birth means a fence on an unused slot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ForkClosure {
    key: Option<[u8; 32]>,
    pub birth: Option<ControlBirth>,
    vacancy: Option<VacantTarget>,
    expired_at: Option<Timestamp>,
}

impl ForkClosure {
    pub fn expired_at(self) -> Option<Timestamp> { self.expired_at }

    pub fn never_admitted(self) -> bool { step::is_unadmitted(self.birth.is_some(), self.expired_at.is_some()) }

    /// Only a keyed, explicitly retired vacancy produces local discard evidence.
    pub fn unborn_discard(self) -> Option<ForkClaim> {
        if self.expired_at.is_some() { return None; }
        let (source, feed_key) = self.vacancy?;
        Some(ForkClaim { key: self.key?, source, feed_key })
    }

    pub fn disposition(self) -> ForkDisposition {
        if self.never_admitted() { ForkDisposition::NeverAdmitted } else { ForkDisposition::Discarded }
    }

    /// Whether the target of a vacancy is there exactly when a keyed order found one, and can be forked from.
    fn names_vacancy(self, id: Id) -> bool {
        step::vacancy_stands(self.vacancy.is_some(), self.birth.is_some(), self.key.is_some())
            && self.vacancy.is_none_or(|(source, _)| step::target_stands(
                source.parent == [0; 16], source.parent == id, source.cut.position, source.cut.time_micros.is_some(),
            ))
    }

    fn valid(self, id: Id) -> bool {
        use rtdb_value::lapse::{ForkWindow, WitnessedLower};
        if !self.names_vacancy(id) { return false; }
        let window = match (self.birth, self.key) {
            (Some(birth), key) => birth.window(key),
            (None, Some(key)) => super::fork_issue(&key).map(|issued_millis| ForkWindow::Unseen { issued_millis }),
            (None, None) => return self.expired_at.is_none(),
        };
        window.is_some_and(|window| self.expired_at.is_none_or(|stamp|
            window.expired(Some(WitnessedLower::from_persisted_widened(stamp)))))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Retirement {
    Unborn(ForkClosure),
    Member { root: Id, birth: Birth, closure: Option<ForkClosure> },
    DroppedFork { root: Id, source: FamilyCut, feed_key: Option<[u8; 32]>, key: [u8; 32], filtered: bool },
}

// A keyed vacancy alone needs a target. A control frame borrows its retired birth.
type StoredControl = (u64, u64, bool, i64);
type StoredClosure = (Option<[u8; 32]>, Option<StoredControl>, Option<Timestamp>, Option<VacantTarget>);
pub(super) type StoredRetirement = (Option<(Id, super::StoredOrigin<()>)>, Option<([u8; 32], bool)>, Option<StoredClosure>);

impl Retirement {
    pub(crate) fn root(self) -> Option<Id> {
        match self { Self::Unborn(_) => None, Self::Member { root, .. } | Self::DroppedFork { root, .. } => Some(root) }
    }

    pub(crate) fn birth(self) -> Option<Birth> {
        match self {
            Self::Unborn(_) => None,
            Self::Member { birth, .. } => Some(birth),
            Self::DroppedFork { source, feed_key, .. } => Some(Birth::Fork { source, feed_key }),
        }
    }

    pub(super) fn closure(self) -> Option<ForkClosure> {
        match self { Self::Unborn(fence) => Some(fence), Self::Member { closure, .. } => closure, Self::DroppedFork { .. } => None }
    }

    pub(crate) fn retry_key(self) -> Option<[u8; 32]> {
        match self {
            Self::DroppedFork { key, .. } => Some(key),
            Self::Unborn(_) | Self::Member { .. } => self.closure().and_then(|closed| closed.key),
        }
    }

    pub(super) fn store(self) -> StoredRetirement {
        let member = self.root().zip(self.birth().map(Birth::stored));
        let dropped = if let Self::DroppedFork { key, filtered, .. } = self { Some((key, filtered)) } else { None };
        (member, dropped, self.closure().map(|closed| {
            let control = closed.birth.map(|b| (b.first_frame, b.end, b.filtered, b.began_millis));
            (closed.key, control, closed.expired_at, closed.vacancy)
        }))
    }

    pub(super) fn load(id: Id, (member, dropped, stored): StoredRetirement) -> Option<Self> {
        let member = match member {
            Some((root, birth)) => Some((root, Birth::reopen(id, root, birth)?)),
            None => None,
        };
        if let Some(order) = dropped { return Self::load_dropped(id, member?, order, stored.is_some()); }
        let Some((key, control, expired_at, vacancy)) = stored else {
            let (root, birth) = member?;
            return Some(Self::Member { root, birth, closure: None });
        };
        let birth = Self::load_control(member, control)?;
        let closed = ForkClosure { key, birth, expired_at, vacancy };
        if id == [0; 16] || !closed.valid(id) { return None; }
        Some(match member {
            Some((root, birth)) => Self::Member { root, birth, closure: Some(closed) },
            None => Self::Unborn(closed),
        })
    }

    /// Only an attached fork leaves its order behind, and it has no closure.
    fn load_dropped(id: Id, member: (Id, Birth), (key, filtered): ([u8; 32], bool), closed: bool) -> Option<Self> {
        let (root, Birth::Fork { source, feed_key }) = member else { return None };
        if id == [0; 16] || closed || super::fork_issue(&key).is_none() { return None; }
        Some(Self::DroppedFork { root, source, feed_key, key, filtered })
    }

    /// The control frames of a closure belong to a fork, and a fork that is closed has them.
    fn load_control(member: Option<(Id, Birth)>, control: Option<StoredControl>) -> Option<Option<ControlBirth>> {
        match (member, control) {
            (Some((_, Birth::Fork { source, .. })), Some((first_frame, end, filtered, began_millis))) =>
                Some(Some(ControlBirth { source, first_frame, end, filtered, began_millis })),
            (None, None) => Some(None),
            _ => None,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum ForkReplay<T> {
    Vacant,
    Born(T),
    Closed(ForkClosure),
    Spent,
    Occupied,
}

/// Only an order naming the prepared child may supply its live engine.
/// An order without a birth receipt can retire a vacant slot only.
pub enum ForkReservation<'a> {
    Unborn,
    Born(&'a mut MemoryDatabase),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Discard {
    Closed(ForkClosure),
    AttachSelected,
    Occupied,
    Spent,
}

impl<A: FamilyWriters> FamilySet<A> {
    /// A different operation learns only that the identity is spent.
    pub fn fork_closure(&self, id: Id, claim: Option<ForkClaim>) -> Option<ForkClosure> {
        let closed = self.retired.get(&id)?.closure()?;
        if closed.key != claim.map(|q| q.key) { return None; }
        if let Some(q) = claim {
            let exact = match closed.birth {
                None => closed.vacancy == Some((q.source, q.feed_key)),
                Some(birth) => birth.filtered == q.source.filtered && self.matches_retired_fork(id, claim_parent(q), q.feed_key),
            };
            if !exact { return None; }
        }
        Some(closed)
    }

    /// The host matches a live birth against its order. It cannot supply
    /// any expiry or discard conclusion, even when the member has gone.
    pub fn replay_fork<T>(
        &self, id: Id, child: Option<&MemoryDatabase>, claim: Option<ForkClaim>, birth: Option<T>,
    ) -> Result<ForkReplay<T>, Anomaly> {
        self.check_claimed_key(id, claim)?;
        match step::replay_slot(self.retired.contains_key(&id), child.is_some(), birth.is_some(), self.fresh(id)) {
            ReplaySlot::Contradicted => Err(invalid("Retired fork still has a live member")),
            ReplaySlot::Retired => Ok(self.fork_closure(id, claim).map_or(ForkReplay::Spent, ForkReplay::Closed)),
            ReplaySlot::Vacant => Ok(ForkReplay::Vacant),
            ReplaySlot::Missing => Err(invalid("Missing family member for fork replay")),
            ReplaySlot::Live => {
                let child = child.ok_or_else(|| invalid("Missing family member for fork replay"))?;
                self.replay_live(id, child, claim, birth)
            }
        }
    }

    fn check_claimed_key(&self, id: Id, claim: Option<ForkClaim>) -> Result<(), Anomaly> {
        if claim.is_some_and(|q| self.fork_key_conflicts(id, q.key)) {
            return Err(invalid("Retry key belongs to a different fork"));
        }
        Ok(())
    }

    /// Whether the live member was prepared under this key.
    fn prepared_under(&self, id: Id, key: Option<[u8; 32]>) -> bool {
        self.fork_admission(id).is_some_and(|admission| admission.preparation.key == key)
    }

    fn replay_live<T>(
        &self, id: Id, child: &MemoryDatabase, claim: Option<ForkClaim>, birth: Option<T>,
    ) -> Result<ForkReplay<T>, Anomaly> {
        if child.id != id { return Err(invalid("Wrong child for fork replay")); }
        self.check_member(child)?;
        let direct = self.route(id) == Some(MemberRoute::Direct);
        let claimed = claim.is_none_or(|q| matches_live(q, self, id));
        if !step::receipt_stands(birth.is_some(), direct, self.prepared_under(id, claim.map(|q| q.key)), claimed) {
            return Err(invalid("Wrong reservation for fork replay"));
        }
        if child.is_terminal() { return Ok(ForkReplay::Spent); }
        Ok(birth.map_or(ForkReplay::Occupied, ForkReplay::Born))
    }

    pub fn discard_fork(
        &mut self, id: Id, claim: Option<ForkClaim>, reservation: ForkReservation<'_>,
    ) -> Result<Discard, Anomaly> {
        self.close_fork(id, claim, reservation, None)
    }

    /// Expiry is a different decision from explicit discard. Re-evaluate the
    /// clock against the selected native preparation under the exclusive turn.
    pub fn expire_fork(
        &mut self, id: Id, claim: Option<ForkClaim>, reservation: ForkReservation<'_>, lower: rtdb_value::lapse::WitnessedLower,
    ) -> Result<Discard, Anomaly> {
        self.close_fork(id, claim, reservation, Some(lower.as_timestamp()))
    }

    fn close_fork(
        &mut self, id: Id, claim: Option<ForkClaim>, reservation: ForkReservation<'_>, expired_at: Option<Timestamp>,
    ) -> Result<Discard, Anomaly> {
        self.check_claimed_key(id, claim)?;
        if !transition_step::names_reservation(u128::from_be_bytes(id)) {
            return Err(invalid("Missing reserved child identity"));
        }
        match reservation {
            ForkReservation::Unborn => self.close_unborn(id, claim, expired_at),
            ForkReservation::Born(child) => self.discard_born(id, claim, child, expired_at),
        }
    }

    /// An order without a birth fences a slot only while nothing has used it.
    fn close_unborn(&mut self, id: Id, claim: Option<ForkClaim>, expired_at: Option<Timestamp>) -> Result<Discard, Anomaly> {
        match transition_step::unborn_slot(self.fresh(id), self.retired.contains_key(&id)) {
            UnbornSlot::Vacant => {
                let key = claim.map(|q| q.key);
                let closed = ForkClosure { key, birth: None, expired_at, vacancy: claim.map(|q| (q.source, q.feed_key)) };
                if !closed.valid(id) { return Err(invalid("Invalid fork key or expiry witness")); }
                if let Some(key) = key { self.orders.insert(key, id); }
                self.retired.insert(id, Retirement::Unborn(closed));
                Ok(Discard::Closed(closed))
            }
            UnbornSlot::Spent => Ok(Discard::Spent),
            UnbornSlot::Occupied => Ok(Discard::Occupied),
        }
    }

    /// Whether the reservation of a live fork has been attached. A member without one has no answer.
    fn attach_decision(&self, id: Id) -> Option<bool> {
        match self.route(id) {
            Some(MemberRoute::Reserved) => Some(false),
            Some(MemberRoute::Attached) => Some(true),
            Some(MemberRoute::Direct) | None => None,
        }
    }

    fn discard_born(
        &mut self, id: Id, claim: Option<ForkClaim>, child: &mut MemoryDatabase, expired_at: Option<Timestamp>,
    ) -> Result<Discard, Anomaly> {
        self.check_member(child)?;
        if claim.is_some_and(|q| !matches_live(q, self, id) || !self.prepared_under(id, Some(q.key))) {
            return Err(invalid("Wrong fork retirement target"));
        }
        match transition_step::born_discard(
            u128::from_be_bytes(id), u128::from_be_bytes(child.id), self.root(id).map(u128::from_be_bytes), self.attach_decision(id),
        ) {
            BornDiscard::WrongChild => Err(invalid("Expected the reserved fork child for discard")),
            BornDiscard::NoReservation => Err(invalid("Expected a fork reservation")),
            BornDiscard::KeepAttached => Ok(Discard::AttachSelected),
            BornDiscard::End => self.end_born(id, claim.map(|q| q.key), child, expired_at),
        }
    }

    /// Retire the reserved child with the coordinates of its birth.
    fn end_born(
        &mut self, id: Id, key: Option<[u8; 32]>, child: &mut MemoryDatabase, expired_at: Option<Timestamp>,
    ) -> Result<Discard, Anomaly> {
        let prepared = self.preparation(id).ok_or_else(|| invalid("Missing preparation"))?;
        if prepared.key != key { return Err(invalid("Wrong reservation key")); }
        let birth = ControlBirth {
            source: self.fork_source(id).ok_or_else(|| invalid("Missing fork source"))?,
            first_frame: child.first_frame_position().ok_or_else(|| invalid("Missing birth control frame"))?,
            end: child.head, filtered: self.filter_digest(id).is_some(), began_millis: prepared.began_millis,
        };
        let closed = ForkClosure { key, birth: Some(birth), expired_at, vacancy: None };
        if !closed.valid(id) { return Err(invalid("Invalid fork retirement")); }
        self.retire_member(child, Some(closed))?;
        Ok(Discard::Closed(closed))
    }

    /// The host has matched the exact order. Publish its route in the same
    /// directory replacement as the host's Attach receipt.
    #[cfg(test)]
    pub(crate) fn attach_fork(&mut self, child: &MemoryDatabase) -> Result<(), Anomaly> {
        let preparation = self.preparation(child.id).ok_or_else(|| invalid("Expected a reserved fork"))?;
        if preparation.key.is_some() { return Err(invalid("A keyed attachment needs its clock witness")); }
        let lower = LocalClock::Logical.witness(child.state.time).ok_or_else(|| invalid("Missing birth stamp"))?;
        self.attach_fork_at(child, lower)
    }

    pub fn attach_fork_at(
        &mut self, child: &MemoryDatabase, lower: rtdb_value::lapse::WitnessedLower,
    ) -> Result<(), Anomaly> {
        self.check_member(child)?;
        if child.is_terminal() { return Err(Anomaly::gone("The fork has ended")); }
        let member = self.members.get_mut(&child.id).ok_or_else(|| invalid("Unknown fork"))?;
        let Origin::Fork { admission, .. } = &mut member.origin else { return Err(invalid("Expected a fork")); };
        if admission.attached_at.is_some() { return Err(invalid("Expected a reserved fork")); }
        let preparation = admission.preparation;
        if !preparation.allows_attach(lower) { return Err(invalid("Attachment outside the preparation window")); }
        self.reservations.remove(&(preparation.deadline().0, child.id));
        admission.attached_at = Some(lower.as_timestamp());
        Ok(())
    }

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
        self.retire_member(db, None)
    }

    // Only the reservation decision can retire an unpublished child.
    fn retire_member(&mut self, db: &mut MemoryDatabase, closure: Option<ForkClosure>) -> Result<(), Anomaly> {
        self.check_member(db)?;
        if !self.retire_as(db.id, closure) { return Err(invalid("Unknown database to retire")); }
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

    fn reserve_fork(
        &mut self, parent: &MemoryDatabase, at: u64, order: ForkOrder, share: ForkShare<'_>, now: Option<Timestamp>,
    ) -> Result<MemoryDatabase, Anomaly> {
        let ForkOrder { child, feed_key, preparation } = order;
        self.require_published(parent.id)?;
        self.check_member(parent)?;
        self.check_child(child.id)?;
        if preparation.key.is_some_and(|key| self.fork_key_conflicts(child.id, key)) { return Err(invalid("Fork key already claimed")); }
        if !preparation.valid() { return Err(invalid("Invalid fork preparation clock")); }
        self.check_turn()?;
        // Freeze the source reading and the exact canonical selection before
        // acquiring a child lease. A bad selection must not reserve its slot.
        let kind = ForkKind::of(share, &child.token_key)?;
        let source = FamilyCut { database: parent.id, position: at, time: parent.retained(at)?.time };
        let db = {
            let mut family = parent.erasures.lock().expect("memory erase ledger");
            parent.fork_with_birth_locked(child.id, at, child.token_key, share, &mut family, now)?
        };
        let admission = ForkAdmission { preparation, attached_at: None };
        self.begin()?.register(&db, Origin::Fork { source, kind, feed_key, admission })?;
        Ok(db)
    }

    /// The stamp of the rewind, or none for a selection that leaves the head where it is.
    fn rewind_stamp(target: RestoreTarget, source: FamilyCut) -> Result<Option<Timestamp>, Anomaly> {
        match target {
            RestoreTarget::Invalid => Err(invalid("Restore selection changed")),
            RestoreTarget::Retired => Err(Anomaly::from_code(
                rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::CutRetired).code(), "Retired restore cut",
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

    /// Reserve a hidden member. Its engine supports preparation and linked
    /// settlement. Only Attach grants a serving route.
    pub fn fork(
        &mut self, parent: &MemoryDatabase, at: u64, child: KeptCopy, share: ForkShare<'_>,
    ) -> Result<MemoryDatabase, Anomaly> {
        let order = ForkOrder { child, feed_key: None, preparation: super::Preparation::logical(parent) };
        self.reserve_fork(parent, at, order, share, None)
    }

    /// The terminal clock is independent of the preparation's retry clock.
    pub fn fork_at_time(
        &mut self, parent: &MemoryDatabase, at: u64, order: ForkOrder, share: ForkShare<'_>, now: Timestamp,
    ) -> Result<MemoryDatabase, Anomaly> {
        self.reserve_fork(parent, at, order, share, Some(now))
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

/// The host retains its own framing and evidence around a native database.
pub trait FamilyMember {
    fn view(&self) -> &MemoryDatabase;
    /// Persist the clock reading of a stationary retry through the storage protocol.
    /// No stamp, receipt or head may be issued by this operation.
    fn witness(&mut self, lower: rtdb_value::lapse::WitnessedLower) -> Result<(), Anomaly>;
    /// Only members committed by the family directory admit direct mutation.
    /// A separately journaled root supplies a view and persists its own turns.
    fn family_database(&mut self) -> Result<&mut MemoryDatabase, Anomaly>;
    fn record_resolution(&mut self, cut: TimedCut);
    /// A purge can retire evidence in a different member from the caller.
    fn record_collection(&mut self);
}

impl FamilyMember for MemoryDatabase {
    fn view(&self) -> &MemoryDatabase { self }
    fn witness(&mut self, lower: rtdb_value::lapse::WitnessedLower) -> Result<(), Anomaly> {
        self.witness_time(lower.as_timestamp());
        self.reclaim_expired_receipts();
        Ok(())
    }
    fn family_database(&mut self) -> Result<&mut MemoryDatabase, Anomaly> { Ok(self) }
    fn record_resolution(&mut self, _cut: TimedCut) {}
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
                    owner.record_resolution(cut);
                    let db = owner.view();
                    if db.id != id { return Err(invalid("Resolution changed the database identity")); }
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

/// The requested successor and expected commitment. All birth evidence
/// comes from the live family, never from the split request.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SplitTarget {
    pub child: Id,
    pub filter: [u8; 32],
}

/// The database identity belongs to the writer binding, even while the
/// register is serving and has no fence receipt to inspect.
pub trait MemberWriter: rtdb_typed::suspension::Writer {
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

    /// Suspension bars fresh preparations even at a retained parent cut.
    /// Attach and discard settle a reservation that already exists.
    pub fn fork_registered<S>(
        &mut self, parent: SealWriter<'_, Registered, &S>, at: u64,
        order: ForkOrder, share: ForkShare<'_>, now: Timestamp,
    ) -> Result<MemoryDatabase, Anomaly> {
        parent.require_opening()?;
        if parent.suspended.is_some() { return Err(invalid("The fork parent is suspended")); }
        self.reserve_fork(parent.database, at, order, share, Some(now))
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
            return Err(invalid("The hold decision was not taken over the suspension that stands"));
        }
        let parent = self.parent_cut(database.id).map(|cut| uuid::Uuid::from_bytes(cut.database));
        statement.check_local_head(custody, parent, held).map_err(|reason| invalid(match reason {
            LocalRefusal::Custody => "Managed data requires a custody decision before drop",
            LocalRefusal::Restore => "Local families have no hidden restore",
            LocalRefusal::Fence => "The hold decision did not read through the suspension fence",
            LocalRefusal::Parent => "The hold decision names a database that is not the branch's parent",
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
    OutstandingWork,
    NotReserved(Id),
    WrongCut(Id),
    WrongFilter(Id),
    Database(Anomaly),
}

impl<F> From<Anomaly> for SealError<F> {
    fn from(error: Anomaly) -> Self { Self::Database(error) }
}

impl ForkKind {
    fn of(share: ForkShare<'_>, token_key: &[u8; 32]) -> Result<Self, Anomaly> {
        Ok(match share {
            ForkShare::Continue => Self::Continue,
            ForkShare::Branch(None) => Self::WholeBranch,
            ForkShare::Branch(Some(filter)) => Self::Filtered(fork_filter_digest(&fork_filter_salt(token_key), filter)?),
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

    /// The actual selection inherited at birth, salted with the child's
    /// token key. An unfiltered fork carries no filter commitment.
    pub fn filter_digest(&self, child: Id) -> Option<[u8; 32]> {
        match self.fork_kind(child)? {
            ForkKind::Filtered(digest) => Some(digest),
            ForkKind::Continue | ForkKind::WholeBranch => None,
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

    /// Reconcile the retained host order of an attached child after ordinary Drop.
    /// This does not open a closure or establish that the child was never published.
    pub fn matches_spent_fork(&self, id: Id, claim: ForkClaim) -> bool {
        matches!(self.retired.get(&id),
            Some(Retirement::DroppedFork { key, source, feed_key, filtered, .. })
                if *key == claim.key && *source == claim_parent(claim)
                    && *feed_key == claim.feed_key && *filtered == claim.source.filtered)
    }

    /// Expiry, discard and Drop forget the selection but preserve the exact birth.
    pub fn matches_retired_fork(&self, id: Id, source: FamilyCut, feed_key: Option<[u8; 32]>) -> bool {
        self.retired_birth(id) == Some(Birth::Fork { source, feed_key })
    }

    /// Check a retained host order without trusting it as evidence of birth.
    pub fn matches_fork(
        &self, child: &MemoryDatabase, source: FamilyCut, share: ForkShare<'_>, feed_key: Option<[u8; 32]>,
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
        // At its birth frame Continue has rebound ordinary deadlines and
        // reactions. Keyed lanes can instead reopen at the cut, which needs
        // a rebuild agreement this operation cannot convey.
        let keyed = parent.state.reactions.enrollments().any(|entry| entry.layout().is_some());
        let ordinary = !parent.state.deadlines.is_empty() || !parent.state.reactions.is_empty();
        family_step::seal(
            expected.agrees(parent.family_cut()), child.is_some_and(|db| self.descends(family, parent, expected, db)),
            child.is_some_and(|db| self.published(db.id)), matches!(kind, Some(ForkKind::WholeBranch | ForkKind::Continue)),
            suspended, child.is_some_and(|db| db.first_frame_position() == Some(db.head)),
            kind == Some(ForkKind::Continue), ordinary, keyed,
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
            family_step::Seal::OutstandingWork => Err(SealError::OutstandingWork),
            family_step::Seal::Admit => {
                let route = TerminalRoute::Successor { child: child.ok_or(SealError::WrongParent(None))?.id, retention };
                Ok(family.seal(DatabaseId(parent.id), Terminal { cut: parent.cut(), expired: false, route }))
            }
        }
    }

    /// Whether the parent holds the source of the split and the arity fits it.
    fn splits_from(
        family: &Family, parent: &MemoryDatabase, closing: FamilyCut, source: Option<FamilyCut>, children: usize,
    ) -> bool {
        let from = transition_step::named_or(source, closing);
        let inherited = family.inherits_decision(DatabaseId(parent.id), &LogCut {
            log: LogId::of(DatabaseId(from.database)), through: Version(from.position),
        });
        family_step::split_shape(
            source.is_some(), children, closing.position, closing.time.is_some(), from.position, from.time.is_some(),
        ) && family_step::split_lineage(inherited, from.database == parent.id, from.position, parent.head)
    }

    fn admit_split_child<F>(&self, family: &Family, child: &SplitTarget, from: FamilyCut) -> Result<(), SealError<F>> {
        let key = child.child;
        let attached = self.fork_source(key).filter(|_| self.published(key) && family.terminal(DatabaseId(key)).is_none());
        let direct = family.live_child_of(DatabaseId(key), DatabaseId(from.database), Version(from.position));
        let decision = transition_step::admits_child(
            attached.is_some(), direct, attached.is_some_and(|actual| actual.agrees(from)), self.filter_digest(key) == Some(child.filter),
        );
        match decision {
            SplitChild::Admit => Ok(()),
            SplitChild::NotReserved => Err(SealError::NotReserved(key)),
            SplitChild::WrongCut => Err(SealError::WrongCut(key)),
            SplitChild::WrongFilter => Err(SealError::WrongFilter(key)),
        }
    }

    /// Replacement or split, in caller-specified interval order. Nothing is
    /// sealed until every fork is attached and ancestry and filters agree.
    /// Only the parent lends authority. The children contribute their recorded
    /// birth commitments, never writer authority for the parent.
    pub fn seal_split<F>(
        &mut self, writer: SealWriter<'_, A, F>, closing: FamilyCut, source: Option<FamilyCut>, children: &[SplitTarget],
        retention: TerminalRetention,
    ) -> Result<TimedCut, SealError<F>> {
        let (parent, mut family) = self.open_seal(writer)?;
        let head = parent.family_cut();
        if !closing.agrees(head) { return Err(SealError::HeadMoved(head)); }
        if !Self::splits_from(&family, parent, closing, source, children.len()) {
            return Err(invalid("Invalid split source or arity").into());
        }
        let mut seen = BTreeSet::new();
        for child in children {
            if !transition_step::splits_into(&child.child, child.child == parent.id, seen.insert(child.child)) {
                return Err(invalid("Invalid split child identity").into());
            }
            self.admit_split_child::<F>(&family, child, transition_step::named_or(source, closing))?;
        }
        let route = TerminalRoute::Split { source, children: children.to_vec(), retention };
        Ok(family.seal(DatabaseId(parent.id), Terminal { cut: parent.cut(), expired: false, route }))
    }
}
