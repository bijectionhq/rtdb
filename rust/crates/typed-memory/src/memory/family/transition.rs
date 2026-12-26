//! One exclusive owner lends the engines for the duration of a transition.
//! The directory checks admission before issuing a turn. A failed descendant
//! resolution remains in the same erase ledger that masks it on every read.
use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_history::{basis::RestoreLink, fork_filter::ForkFilter, lineage::{fork_filter_digest, fork_filter_salt}};
use rtdb_value::{coord::{DatabaseId, LogCut, LogId, TimedCut, Version}, error::Anomaly, timestamp::Timestamp};

use super::{Families, ForkShare, Id, KeptCopy, LocalClock, MemberRoute, MemoryDatabase, Origin, Turn, invalid};
use super::super::family_step::{self, RestoreTarget, Settlement, SplitChild};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod transition_step;

use transition_step::{BornDiscard, Control, UnbornSlot};

/// Genesis carries no stamp. A later selection binds the exact reading.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct FamilyCut {
    pub database: Id,
    pub position: u64,
    pub time: Option<Timestamp>,
}

impl FamilyCut {
    fn agrees(self, other: Self) -> bool {
        family_step::same_family_cut(
            u128::from_be_bytes(self.database), self.position, self.time.map(|stamp| stamp.0),
            u128::from_be_bytes(other.database), other.position, other.time.map(|stamp| stamp.0),
        )
    }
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
        self.inherited_restores.as_ref()?.last().copied()
    }

    pub fn birth_position(&self) -> u64 { self.birth }

    pub(in crate::memory) fn inherited_through(&self, at: u64) -> Vec<RestoreLink> {
        self.inherited_restores.iter().flat_map(|links| links.iter().copied())
            .chain(self.restore_history()).take_while(|link| transition_step::marked_by(link.marker.0, at)).collect()
    }

    pub fn terminal_cut(&self) -> Option<TimedCut> {
        self.erasures.lock().expect("memory erase ledger").terminal(DatabaseId(self.id))
    }

    pub fn is_terminal(&self) -> bool { self.terminal_cut().is_some() }

    /// The host decides whether the custody hold is still active. The seal,
    /// its exact ceiling, the current head and the floor belong to the engine.
    pub fn fork_cut(&self, at: u64, held: bool) -> ForkCut {
        use family_step::ForkAccess;
        use rtdb_history::basis::Selection;
        match family_step::fork_access(at, self.terminal_cut().map(|cut| cut.basis.position()), held) {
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
    /// Absent for an unchanged parent even if a copy was requested.
    pub marker: Option<TimedCut>,
    pub copy: Option<MemoryDatabase>,
}

/// The host matches its retry key and request before presenting the retained decision.
/// A missing key says nothing about the child identity.
pub enum ForkReceipt<T> {
    Missing,
    Born(T),
    Expired,
    Discarded,
}

#[derive(Debug, PartialEq, Eq)]
pub enum ForkReplay<T> {
    Vacant,
    Born(T),
    Expired,
    Discarded,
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
    RetiredUnborn,
    Ended,
    AttachSelected,
    Occupied,
    Spent,
}

impl Families {
    /// Read the receipt, directory and child from one family publication.
    /// An exact disposition survives retirement. A birth receipt alone cannot
    /// bring back an ended child, even while its sealed history is retained.
    pub fn replay_fork<T>(
        &self, id: Id, child: Option<&MemoryDatabase>, receipt: ForkReceipt<T>,
    ) -> Result<ForkReplay<T>, Anomaly> {
        if self.retired.contains_key(&id) {
            return Ok(match receipt {
                ForkReceipt::Expired => ForkReplay::Expired,
                ForkReceipt::Discarded => ForkReplay::Discarded,
                ForkReceipt::Missing | ForkReceipt::Born(_) => ForkReplay::Spent,
            });
        }
        let Some(child) = child else {
            return match receipt {
                ForkReceipt::Missing if self.fresh(id) => Ok(ForkReplay::Vacant),
                ForkReceipt::Missing | ForkReceipt::Born(_) | ForkReceipt::Discarded | ForkReceipt::Expired =>
                    Err(invalid("Missing family member for fork replay")),
            };
        };
        if child.id != id { return Err(invalid("Wrong child for fork replay")); }
        self.check_member(child)?;
        match receipt {
            ForkReceipt::Discarded | ForkReceipt::Expired => Err(invalid("Fork disposition without retirement")),
            ForkReceipt::Born(_) if self.route(id) == Some(MemberRoute::Direct) => Err(invalid("A direct member has no fork receipt")),
            ForkReceipt::Missing | ForkReceipt::Born(_) if child.is_terminal() => Ok(ForkReplay::Spent),
            ForkReceipt::Born(birth) => Ok(ForkReplay::Born(birth)),
            ForkReceipt::Missing => Ok(ForkReplay::Occupied),
        }
    }

    /// Decide a new discard under the exclusive family borrow. A replay is
    /// answered by the installed decision, which replaces the old fork receipt.
    pub fn discard_fork(&mut self, id: Id, reservation: ForkReservation<'_>) -> Result<Discard, Anomaly> {
        let reserved = u128::from_be_bytes(id);
        if !transition_step::names_reservation(reserved) { return Err(invalid("Missing reserved child identity")); }
        match reservation {
            ForkReservation::Unborn => match transition_step::unborn_slot(self.fresh(id), self.retired.contains_key(&id)) {
                UnbornSlot::Vacant => {
                    self.retired.insert(id, None);
                    Ok(Discard::RetiredUnborn)
                }
                UnbornSlot::Spent => Ok(Discard::Spent),
                UnbornSlot::Occupied => Ok(Discard::Occupied),
            },
            ForkReservation::Born(child) => self.discard_born(id, child),
        }
    }

    fn discard_born(&mut self, id: Id, child: &mut MemoryDatabase) -> Result<Discard, Anomaly> {
        self.check_member(child)?;
        let attached = match self.route(id) {
            Some(MemberRoute::Reserved) => Some(false),
            Some(MemberRoute::Attached) => Some(true),
            Some(MemberRoute::Direct) | None => None,
        };
        match transition_step::born_discard(
            u128::from_be_bytes(id), u128::from_be_bytes(child.id), self.root(id).map(u128::from_be_bytes), attached,
        ) {
            BornDiscard::WrongChild => Err(invalid("Expected the reserved fork child for discard")),
            BornDiscard::NoReservation => Err(invalid("Expected a fork reservation")),
            BornDiscard::KeepAttached => Ok(Discard::AttachSelected),
            BornDiscard::End => {
                self.retire_member(child)?;
                Ok(Discard::Ended)
            }
        }
    }

    /// The host has matched the exact order. Publish its route in the same
    /// directory replacement as the host's Attach receipt.
    pub fn attach_fork(&mut self, child: &MemoryDatabase) -> Result<(), Anomaly> {
        self.check_member(child)?;
        if child.is_terminal() { return Err(Anomaly::gone("The fork has ended")); }
        let member = self.members.get_mut(&child.id).ok_or_else(|| invalid("Unknown fork"))?;
        match &mut member.origin {
            Origin::Fork { attached, .. } if !*attached => *attached = true,
            Origin::Direct | Origin::Fork { .. } => return Err(invalid("Expected a reserved fork")),
        }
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
    pub fn register_root(&mut self, root: &MemoryDatabase) -> Result<(), Anomaly> {
        root.require_live()?;
        self.check_child(root.id)?;
        if !root.erasures.lock().expect("memory erase ledger").is_root(DatabaseId(root.id)) {
            return Err(invalid("A child cannot be registered as a new root"));
        }
        self.begin()?.register(root, None, Origin::Direct)
    }

    /// Retire the intake identity and release the ledger's history lease together.
    pub fn drop_member(&mut self, db: &mut MemoryDatabase) -> Result<(), Anomaly> {
        self.require_published(db.id)?;
        self.retire_member(db)
    }

    // Only the reservation decision can retire an unpublished child.
    fn retire_member(&mut self, db: &mut MemoryDatabase) -> Result<(), Anomaly> {
        self.check_member(db)?;
        if !self.retire(db.id) { return Err(invalid("Unknown database to retire")); }
        db.drop_database();
        Ok(())
    }

    /// Reserve capacity before an expiry or control operation can publish.
    /// Even a lost reply must record any change. An empty page or a refused
    /// control consumes no epoch. The host must keep the same engine installed.
    pub fn control<T: FamilyMember, R>(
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

    /// Reserve a hidden member. Its engine supports preparation and linked
    /// settlement. Only Attach grants a serving route.
    pub fn fork(
        &mut self, parent: &MemoryDatabase, at: u64, child: KeptCopy, share: ForkShare<'_>,
    ) -> Result<MemoryDatabase, Anomaly> {
        self.require_published(parent.id)?;
        self.check_member(parent)?;
        self.check_child(child.id)?;
        self.check_turn()?;
        // Freeze the source reading and the exact canonical selection before
        // acquiring a child lease. A bad selection must not reserve its slot.
        let filter = match share {
            ForkShare::Continue | ForkShare::Branch(None) => None,
            ForkShare::Branch(Some(filter)) => Some(fork_filter_digest(&fork_filter_salt(&child.token_key), filter)?),
        };
        let source = FamilyCut { database: parent.id, position: at, time: parent.retained(at)?.time };
        let db = parent.fork_with_birth(child.id, at, child.token_key, share)?;
        self.begin()?.register(&db, Some(parent.id), Origin::Fork { source, filter, attached: false })?;
        Ok(db)
    }

    /// A head-only selection consumes no position, clock interval or intake epoch.
    /// A retained copy uses the same turn as a rewind, and is born at the old head.
    pub fn restore(
        &mut self, db: &mut MemoryDatabase, selected: FamilyCut, keep: Option<KeptCopy>,
    ) -> Result<FamilyRestore, Anomaly> {
        self.require_published(db.id)?;
        self.check_member(db)?;
        let time = match db.restore_target(selected) {
            RestoreTarget::Invalid => return Err(invalid("Restore selection changed")),
            RestoreTarget::Retired => return Err(Anomaly::from_code(
                rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::CutRetired).code(), "Retired restore cut",
            )),
            RestoreTarget::Exhausted => return Err(invalid("Restore position exhausted")),
            RestoreTarget::Unchanged => None,
            RestoreTarget::Rewind(_) => Some(LocalClock::Logical.next_stamp(db.state.time)
                .ok_or_else(|| invalid("Restore time exhausted"))?),
        };
        if let Some(copy) = &keep { self.check_child(copy.id)?; }
        let changed = transition_step::takes_turn(time.is_some(), keep.is_some());
        if changed { self.check_turn()?; }
        let (cut, copy) = db.restore_with_copy(selected.position, transition_step::named_or(time, Timestamp::MIN), keep)?;
        if changed {
            // Membership, capacity and prior head were checked under the same exclusive borrow.
            let mut turn = self.begin()?;
            turn.observe(db.id, db.head, db.retention.floor)?;
            if let Some(child) = &copy { turn.register(child, Some(db.id), Origin::Direct)?; }
        }
        Ok(FamilyRestore { marker: transition_step::restore_marker(time.is_some(), cut), copy })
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

impl Turn<'_> {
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
pub struct SplitTarget {
    pub child: Id,
    pub filter: [u8; 32],
}

#[derive(Debug)]
pub enum SealError {
    HeadMoved,
    WrongParent,
    NotReserved(Id),
    WrongCut(Id),
    WrongFilter(Id),
    Database(Anomaly),
}

impl From<Anomaly> for SealError {
    fn from(error: Anomaly) -> Self { Self::Database(error) }
}

impl Families {
    /// The actual selection inherited at birth, salted with the child's
    /// token key. An unfiltered fork carries no filter commitment.
    pub fn filter_digest(&self, child: Id) -> Option<[u8; 32]> {
        match self.members.get(&child)?.origin {
            Origin::Direct => None,
            Origin::Fork { filter, .. } => filter,
        }
    }

    pub fn fork_source(&self, child: Id) -> Option<FamilyCut> {
        match self.members.get(&child)?.origin {
            Origin::Direct => None,
            Origin::Fork { source, .. } => Some(source),
        }
    }

    /// Check a retained host order without trusting it as evidence of birth.
    pub fn matches_fork(
        &self, child: &MemoryDatabase, source: FamilyCut, filter: Option<&ForkFilter>,
    ) -> Result<bool, Anomaly> {
        self.check_member(child)?;
        let Some(actual) = self.fork_source(child.id) else { return Ok(false) };
        let digest = filter.map(|selection| fork_filter_digest(&fork_filter_salt(&child.key), selection)).transpose()?;
        Ok(actual.agrees(source) && self.filter_digest(child.id) == digest)
    }

    pub fn seal_successor(
        &mut self, parent: &mut MemoryDatabase, expected: FamilyCut, successor: Id,
    ) -> Result<TimedCut, SealError> {
        self.require_published(parent.id)?;
        self.check_member(parent)?;
        let mut family = parent.erasures.lock().expect("memory erase ledger");
        let id = DatabaseId(parent.id);
        if !family.open(id) { return Err(Anomaly::gone("The memory database is sealed").into()); }
        let direct = self.root(successor) == self.root(parent.id)
            && family.live_child_of(DatabaseId(successor), id, Version(parent.head))
            && family.terminal(DatabaseId(successor)).is_none();
        match family_step::seal(expected.agrees(parent.family_cut()), direct) {
            family_step::Seal::HeadMoved => Err(SealError::HeadMoved),
            family_step::Seal::WrongParent => Err(SealError::WrongParent),
            family_step::Seal::Admit => {
                family.seal(id, parent.cut());
                Ok(parent.cut())
            }
        }
    }

    /// Attachment publishes the fork without spending its reservation.
    /// Replacement or split, in caller-specified interval order. Nothing is
    /// sealed until all reservations, ancestry and filter commitments agree.
    pub fn seal_split(
        &mut self, parent: &mut MemoryDatabase, closing: FamilyCut, source: Option<FamilyCut>, children: &[SplitTarget],
    ) -> Result<Id, SealError> {
        self.require_published(parent.id)?;
        self.check_member(parent)?;
        let mut family = parent.erasures.lock().expect("memory erase ledger");
        let id = DatabaseId(parent.id);
        if !family.open(id) { return Err(Anomaly::gone("The memory database is sealed").into()); }
        if !closing.agrees(parent.family_cut()) { return Err(SealError::HeadMoved); }
        let explicit_source = source.is_some();
        let source = transition_step::named_or(source, closing);
        if !family_step::split_shape(
            explicit_source, children.len(), closing.position, closing.time.is_some(), source.position, source.time.is_some(),
        ) {
            return Err(invalid("Invalid split source or arity").into());
        }
        let inherited = family.inherits_decision(id, &LogCut {
            log: LogId::of(DatabaseId(source.database)), through: Version(source.position),
        });
        if !family_step::split_lineage(inherited, source.database == parent.id, source.position, parent.head) {
            return Err(invalid("Invalid split source or arity").into());
        }
        let mut seen = BTreeSet::new();
        for child in children {
            let key = child.child;
            if !transition_step::splits_into(&key, key == parent.id, seen.insert(key)) {
                return Err(invalid("Invalid split child identity").into());
            }
            let reserved = self.fork_source(key).filter(|_| family.terminal(DatabaseId(key)).is_none());
            let direct = family.live_child_of(DatabaseId(key), DatabaseId(source.database), Version(source.position));
            let decision = transition_step::admits_child(
                reserved.is_some(),
                direct,
                reserved.is_some_and(|actual| actual.agrees(source)),
                self.filter_digest(key) == Some(child.filter),
            );
            match decision {
                SplitChild::Admit => {},
                SplitChild::NotReserved => return Err(SealError::NotReserved(key)),
                SplitChild::WrongCut => return Err(SealError::WrongCut(key)),
                SplitChild::WrongFilter => return Err(SealError::WrongFilter(key)),
            }
        }
        let first = children.first().ok_or_else(|| invalid("Missing split successor"))?.child;
        family.seal(id, parent.cut());
        Ok(first)
    }
}
