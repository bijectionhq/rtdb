//! Declared change interests: a row deadline that each matching commit arms.
//!
//! An interest names a deadline, by a row and a purpose, and selects changes of one table. The first matching commit arms the
//! deadline at once, in its own record. While the deadline is armed or fired, later matching commits join it. A handler ends the
//! event with an ordinary cancel, in the commit that holds its effects. If a matching commit came after the firing, that same
//! cancel arms the deadline again, so no change goes untold.
//!
//! The interest ends with its row, like every deadline of it.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_history::row_deadline::{Armed, MAX_ROW_DEADLINE_KEY_BYTES, Refusal as SlotRefusal, RowAddress, Slots, removal::fallback_id_nonzero, valid_role};
use {rtdb_value::{coord::Version, error::{Anomaly, BusyKind, ConflictKind, ForbiddenKind, IncorrectKind, Kind, Result}, hash::Digest, id::TableRef, place::{Selector, split_key}}, rtdb_domain::scope::ScopeFilter};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

use super::{Mutation, RowDeadlineAddress};
use crate::model::{MAX_KEY_BYTES, TableName};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod interest_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod interest_w40_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod interest_w41_step;
use interest_step::{Declares, Held};

pub const MAX_PRINCIPAL_INTERESTS: usize = 32;
pub const MAX_DATABASE_INTERESTS: usize = 256;

/// An interest can select every place of its table, so its edits need the authority to read them all.
pub fn require_read_scope(scope: Option<&ScopeFilter>) -> Result<()> {
    if scope == Some(&ScopeFilter::Unrestricted) { return Ok(()); }
    Err(Anomaly::from_code(Kind::Forbidden(ForbiddenKind::PermissionDenied).code(),
        "A change interest requires unrestricted database read authority"))
}

/// The changes that arm one row deadline.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ChangeInterest {
    /// The deadline that a matching commit arms. It also identifies the interest.
    pub deadline: RowDeadlineAddress,
    pub table: TableName,
    /// The places whose changes match. `None` selects every place.
    pub places: Option<Selector>,
}

impl ChangeInterest {
    pub fn check(&self) -> Result<()> {
        check_address(&self.deadline)?;
        if TableName::new(&self.table.schema, &self.table.name).is_none() {
            return Err(invalid("A change interest needs a typed table"));
        }
        let Some(places) = &self.places else { return Ok(()); };
        places.check().map_err(invalid)?;
        let bounded = match places {
            Selector::Places(places) => places.iter().all(|place| interest_step::names_place(place.len(), MAX_KEY_BYTES)),
            Selector::Family(family) => interest_w40_step::begins_place(family.len(), MAX_KEY_BYTES),
        };
        if bounded { Ok(()) } else { Err(invalid("The place selector exceeds the typed place bounds")) }
    }

    fn selects(&self, place: &[u8]) -> bool { interest_step::selects(self.places.as_ref().map(|places| places.admits(place))) }
}

/// An edit of the interests of a database.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum InterestEdit {
    /// Declares an interest from this commit on. Declaring the same one again changes nothing.
    Declare(ChangeInterest),
    /// Ends an interest with the event that its deadline holds. An interest that is gone changes nothing.
    Withdraw { deadline: RowDeadlineAddress },
}

impl InterestEdit {
    pub fn deadline(&self) -> &RowDeadlineAddress {
        match self {
            Self::Declare(interest) => &interest.deadline,
            Self::Withdraw { deadline } => deadline,
        }
    }

    pub fn check(&self) -> Result<()> {
        match self {
            Self::Declare(interest) => interest.check(),
            Self::Withdraw { deadline } => check_address(deadline),
        }
    }
}

fn check_address(address: &RowDeadlineAddress) -> Result<()> {
    let key = &address.key;
    if !interest_w40_step::names_deadline(
        valid_role(&address.role), key.bytes.len(), MAX_ROW_DEADLINE_KEY_BYTES, key.typed_table().is_some(),
    ) {
        return Err(invalid("A change interest needs the address of a row deadline"));
    }
    Ok(())
}

/// Checks the interest edits of both arms before a mutation is ordered or stored.
pub fn require_admission<'a>(ops: impl IntoIterator<Item = &'a Mutation>) -> Result<()> {
    edits(ops).try_for_each(InterestEdit::check)
}

fn edits<'a>(ops: impl IntoIterator<Item = &'a Mutation>) -> impl Iterator<Item = &'a InterestEdit> {
    ops.into_iter().filter_map(|op| match op { Mutation::Interest(edit) => Some(edit), _ => None })
}

/// A declared interest and the principal that it is charged to.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct DeclaredInterest {
    pub principal: Digest,
    pub interest: ChangeInterest,
}

/// What brings the interests of an earlier history back: each is armed once, under an event that nobody has seen.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Rearm {
    /// The restore whose marker is this commit.
    Restore(Version),
    /// The birth of a child that continues its parent.
    Birth([u8; 32]),
}

impl Rearm {
    pub fn event(self, deadline: &RowDeadlineAddress) -> Uuid {
        match self {
            Self::Restore(marker) => event_id(b"rtdb/interest-restored/v1\0", &marker.0.to_be_bytes(), deadline),
            Self::Birth(birth) => event_id(b"rtdb/interest-continued/v1\0", &birth, deadline),
        }
    }
}

/// The interests of a database at one ordered version.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct InterestRegistry(BTreeMap<RowDeadlineAddress, DeclaredInterest>);

impl InterestRegistry {
    pub fn new(declared: impl IntoIterator<Item = DeclaredInterest>) -> Result<Self> {
        let mut entries = BTreeMap::new();
        for entry in declared {
            if entries.insert(entry.interest.deadline.clone(), entry).is_some() {
                return Err(invalid("A row deadline has two change interests"));
            }
        }
        Ok(Self(entries))
    }

    pub fn is_empty(&self) -> bool { self.0.is_empty() }

    pub fn declared(&self) -> impl Iterator<Item = &DeclaredInterest> { self.0.values() }

    pub fn get(&self, deadline: &RowDeadlineAddress) -> Option<&DeclaredInterest> { self.0.get(deadline) }

    /// The interests that a restore, or the birth of a continuing child, brings back, as slots of their rows.
    pub fn rearm(&self, rearm: Rearm, slots: &mut BTreeMap<RowAddress, Slots>) {
        for deadline in self.0.keys() {
            slots.entry(deadline.row()).or_default().rearm_interest(deadline.role.clone(), rearm.event(deadline));
        }
    }

    /// Decides one commit at `at`. The interests of the rows and tables that it removes, as `removes` tells, end first. Then its
    /// own edits stand, and `observe` names its changes to the interests that remain.
    pub fn decide(
        &self, at: Version, removes: impl Fn(&RowAddress) -> bool, selected: Option<(Digest, &[Mutation])>,
        observe: impl FnOnce(&Self, &mut InterestDecision) -> Result<()>,
    ) -> Result<InterestDecision> {
        let mut decision = InterestDecision { at, slots: BTreeMap::new(), registry: None };
        let mut next = self.clone();
        next.0.retain(|deadline, _| !removes(&deadline.row()));
        if let Some((principal, ops)) = selected {
            for edit in edits(ops) { next.edit(principal, edit, &mut decision)?; }
        }
        observe(&next, &mut decision)?;
        decision.registry = interest_w41_step::replaced(next != *self, next);
        Ok(decision)
    }

    fn edit(&mut self, principal: Digest, edit: &InterestEdit, decision: &mut InterestDecision) -> Result<()> {
        edit.check()?;
        let deadline = edit.deadline();
        let slot = decision.slots.entry(deadline.clone()).or_default();
        if slot.edit.is_some() { return Err(invalid("The submission edits the same change interest twice")); }
        slot.edit = Some(match edit {
            InterestEdit::Declare(interest) => self.declare(principal, deadline, interest)?,
            InterestEdit::Withdraw { .. } => self.withdraw(principal, deadline)?,
        });
        Ok(())
    }

    fn declare(&mut self, principal: Digest, deadline: &RowDeadlineAddress, interest: &ChangeInterest) -> Result<SlotChange> {
        let held = self.0.get(deadline).map(|entry| Held { owned: entry.principal == principal, same: entry.interest == *interest });
        let owned = self.0.values().filter(|entry| entry.principal == principal).count();
        match interest_step::declares(held, owned, self.0.len(), MAX_PRINCIPAL_INTERESTS, MAX_DATABASE_INTERESTS) {
            Declares::New => { self.0.insert(deadline.clone(), DeclaredInterest { principal, interest: interest.clone() }); }
            Declares::Again => {}
            Declares::NotOwned => return Err(not_owned()),
            Declares::Conflict => return Err(Anomaly::from_code(Kind::Conflict(ConflictKind::Conflict).code(),
                "The row deadline has a change interest that selects something else")),
            Declares::Full => return Err(Anomaly::from_code(Kind::Busy(BusyKind::Busy).code(), "The change interest quota is full")),
        }
        Ok(SlotChange::Declare)
    }

    fn withdraw(&mut self, principal: Digest, deadline: &RowDeadlineAddress) -> Result<SlotChange> {
        if self.0.get(deadline).is_some_and(|entry| entry.principal != principal) { return Err(not_owned()); }
        self.0.remove(deadline);
        Ok(SlotChange::Withdraw)
    }

    /// Notes the changed rows of a commit, each by its table and storage key. A key without a place, as a row that SQL wrote
    /// can have, tells every interest on its table.
    pub fn observe_rows<'a>(&self, decision: &mut InterestDecision, rows: impl IntoIterator<Item = (&'a TableRef, &'a [u8])>) {
        if self.is_empty() { return; }
        let (mut places, mut unplaced) = (BTreeSet::new(), BTreeSet::new());
        for (table, key) in rows {
            if self.on(table).next().is_none() { continue; }
            match split_key(key) {
                Some((place, _)) => { places.insert((table, place)); }
                None => { unplaced.insert(table.clone()); }
            }
        }
        self.observe_places(decision, places);
        self.observe_tables(decision, &unplaced);
    }

    /// Notes changed places, where a commit or an erase names no row of them.
    pub fn observe_places<'a>(&self, decision: &mut InterestDecision, places: impl IntoIterator<Item = (&'a TableRef, &'a [u8])>) {
        for (table, place) in places {
            for entry in self.on(table).filter(|entry| entry.interest.selects(place)) { decision.observe(&entry.interest.deadline); }
        }
    }

    /// Notes tables that lost something which nobody can name, by a drop for one. Every interest on them is told.
    pub fn observe_tables(&self, decision: &mut InterestDecision, tables: &BTreeSet<TableRef>) {
        for entry in tables.iter().flat_map(|table| self.on(table)) { decision.observe(&entry.interest.deadline); }
    }

    fn on<'a>(&'a self, table: &'a TableRef) -> impl Iterator<Item = &'a DeclaredInterest> {
        self.0.values().filter(move |entry| interest_w40_step::is_on(
            entry.interest.table.schema == table.schema, entry.interest.table.name == table.table,
        ))
    }
}

/// What one commit does with the interests of its database, ready to settle with its rows and its receipt.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InterestDecision {
    at: Version,
    slots: BTreeMap<RowDeadlineAddress, InterestSlotEdit>,
    registry: Option<InterestRegistry>,
}

/// What one commit does with the slot of one interest. It follows the row removals and the deadline edits of the commit.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct InterestSlotEdit {
    edit: Option<SlotChange>,
    observed: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum SlotChange {
    Declare,
    Withdraw,
}

impl InterestDecision {
    pub fn at(&self) -> Version { self.at }

    pub fn is_empty(&self) -> bool { interest_w40_step::does_nothing(self.slots.is_empty(), self.registry.is_some()) }

    pub fn slots(&self) -> impl Iterator<Item = (&RowDeadlineAddress, &InterestSlotEdit)> { self.slots.iter() }

    /// The registry as the commit leaves it, or `None` where the commit changes no interest.
    pub fn registry(&self) -> Option<&InterestRegistry> { self.registry.as_ref() }

    pub fn into_registry(self) -> Option<InterestRegistry> { self.registry }

    fn observe(&mut self, deadline: &RowDeadlineAddress) { self.slots.entry(deadline.clone()).or_default().observed = true; }
}

impl InterestSlotEdit {
    /// Applies the edit to the slots of its row, and returns the deadline that it armed.
    pub fn apply(self, at: Version, deadline: &RowDeadlineAddress, slots: &mut Slots) -> Result<Option<Armed>> {
        match self.edit {
            Some(SlotChange::Declare) => slots.declare_interest(&deadline.role).map_err(|refused| match refused {
                SlotRefusal::Limit => Anomaly::from_code(Kind::Busy(BusyKind::Busy).code(), "The row has no room for another deadline"),
                SlotRefusal::InvalidRole | SlotRefusal::InvalidTime | SlotRefusal::StaleEvent =>
                    Anomaly::from_code(Kind::Conflict(ConflictKind::Conflict).code(), "A deadline of the row has the purpose already"),
            })?,
            Some(SlotChange::Withdraw) => slots.withdraw_interest(&deadline.role),
            None => {}
        }
        if !self.observed { return Ok(None); }
        Ok(slots.observe_interest(&deadline.role, || event_id(b"rtdb/interest-observed/v1\0", &at.0.to_be_bytes(), deadline)))
    }
}

/// The event that arms the deadline of an interest. It follows from what armed it, so a live decision, its replay and a
/// failover give the same one. It is never nil.
fn event_id(domain: &[u8], cause: &[u8], deadline: &RowDeadlineAddress) -> Uuid {
    let mut hasher = Sha256::new_with_prefix(domain);
    for part in [cause, deadline.key.table.schema.as_bytes(), deadline.key.table.table.as_bytes(), &deadline.key.bytes, deadline.role.as_bytes()] {
        hasher.update((part.len() as u64).to_be_bytes());
        hasher.update(part);
    }
    let digest: [u8; 32] = hasher.finalize().into();
    let mut bytes = [0; 16];
    bytes.copy_from_slice(&digest[..16]);
    uuid::Builder::from_custom_bytes(fallback_id_nonzero(bytes, [0; 16])).into_uuid()
}

fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), message)
}

fn not_owned() -> Anomaly {
    Anomaly::from_code(Kind::Forbidden(ForbiddenKind::PermissionDenied).code(), "The authenticated principal does not own the change interest")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::submit::Key;
    use rtdb_history::row_deadline::{Edit, Slot};
    use rtdb_value::place::row_key;

    fn deadline(row: &[u8]) -> RowDeadlineAddress {
        RowDeadlineAddress { key: Key { table: TableRef::new("app", "jobs"), bytes: row_key(b"p", row).into() }, role: "changed".into() }
    }

    fn interest(row: &[u8], places: Option<Selector>) -> ChangeInterest {
        ChangeInterest { deadline: deadline(row), table: TableName::new("app", "seats").unwrap(), places }
    }

    fn declare(row: &[u8], places: Option<Selector>) -> Mutation { Mutation::Interest(InterestEdit::Declare(interest(row, places))) }

    fn declared(registry: &InterestRegistry, principal: Digest, op: Mutation) -> Result<InterestRegistry> {
        let decision = registry.decide(Version(1), |_| false, Some((principal, &[op])), |_, _| Ok(()))?;
        Ok(decision.into_registry().unwrap_or_else(|| registry.clone()))
    }

    #[test]
    fn a_matching_commit_arms_the_deadline_of_the_interest_and_no_other() {
        let table = TableRef::new("app", "seats");
        let registry = declared(&InterestRegistry::default(), [4; 32], declare(b"one", Some(Selector::Places([b"a".to_vec()].into())))).unwrap();
        let registry = declared(&registry, [4; 32], declare(b"all", None)).unwrap();
        let armed = |place: &[u8]| {
            let key = row_key(place, b"row");
            let decision = registry.decide(Version(7), |_| false, None, |held, decision| {
                held.observe_rows(decision, [(&table, key.as_slice()), (&table, key.as_slice())]);
                Ok(())
            }).unwrap();
            assert!(decision.registry().is_none());
            decision.slots().map(|(deadline, _)| deadline.clone()).collect::<Vec<_>>()
        };
        assert_eq!(armed(b"a"), [deadline(b"all"), deadline(b"one")]);
        assert_eq!(armed(b"b"), [deadline(b"all")]);
        let unplaced = registry.decide(Version(8), |_| false, None, |held, decision| {
            held.observe_rows(decision, [(&TableRef::new("app", "other"), &b"\xff"[..]), (&table, &b"\xff"[..])]);
            Ok(())
        }).unwrap();
        assert_eq!(unplaced.slots().count(), 2);
    }

    #[test]
    fn a_cancel_beside_a_later_change_leaves_the_deadline_armed_for_it() {
        let table = TableRef::new("app", "seats");
        let registry = declared(&InterestRegistry::default(), [4; 32], declare(b"row", None)).unwrap();
        let address = deadline(b"row");
        let mut slots = Slots::default();
        slots.declare_interest(&address.role).unwrap();
        let mut change = |at, slots: &mut Slots| {
            let decision = registry.decide(Version(at), |_| false, None, |held, decision| {
                held.observe_places(decision, [(&table, &b"p"[..])]);
                Ok(())
            }).unwrap();
            decision.slots().next().unwrap().1.apply(Version(at), &address, slots).unwrap()
        };
        let first = change(5, &mut slots).unwrap();
        assert_eq!(change(6, &mut slots), None);
        slots.fire(&address.role, first.event_id, 1).unwrap();
        slots.edit(&address.role, Edit::Cancel { event_id: first.event_id }, || unreachable!()).unwrap();
        let own = change(7, &mut slots).expect("the commit of the handler changed the table itself");
        assert_ne!(own.event_id, first.event_id);
        assert_eq!(slots.get(&address.role), Some(Slot::Armed(own)));
    }

    #[test]
    fn an_interest_ends_with_its_row_and_only_its_owner_changes_it() {
        let registry = declared(&InterestRegistry::default(), [4; 32], declare(b"row", None)).unwrap();
        assert_eq!(declared(&registry, [4; 32], declare(b"row", None)).unwrap(), registry);
        assert!(declared(&registry, [4; 32], declare(b"row", Some(Selector::Places([b"a".to_vec()].into())))).is_err());
        assert!(declared(&registry, [5; 32], declare(b"row", None)).is_err());
        let withdraw = Mutation::Interest(InterestEdit::Withdraw { deadline: deadline(b"row") });
        assert!(declared(&registry, [5; 32], withdraw.clone()).is_err());
        assert!(declared(&registry, [4; 32], withdraw).unwrap().is_empty());
        let row = deadline(b"row").row();
        let ended = registry.decide(Version(9), |removed| *removed == row, None, |held, _| { assert!(held.is_empty()); Ok(()) }).unwrap();
        assert!(ended.registry().unwrap().is_empty());
    }

    #[test]
    fn a_principal_and_a_database_hold_a_bounded_number_of_interests() {
        let mut registry = InterestRegistry::default();
        for n in 0..MAX_DATABASE_INTERESTS {
            let principal = [(n / MAX_PRINCIPAL_INTERESTS) as u8; 32];
            registry = declared(&registry, principal, declare(&n.to_be_bytes(), None)).unwrap();
            if n + 1 == MAX_PRINCIPAL_INTERESTS { assert!(declared(&registry, principal, declare(b"more", None)).is_err()); }
        }
        assert!(declared(&registry, [200; 32], declare(b"more", None)).is_err());
    }

    #[test]
    fn a_restore_and_a_birth_bring_every_interest_back_under_an_unseen_event() {
        let registry = declared(&InterestRegistry::default(), [4; 32], declare(b"row", None)).unwrap();
        let address = deadline(b"row");
        let events = [Rearm::Restore(Version(3)), Rearm::Restore(Version(4)), Rearm::Birth([1; 32])].map(|rearm| {
            let mut slots = BTreeMap::new();
            registry.rearm(rearm, &mut slots);
            slots[&address.row()].get(&address.role).unwrap().schedule().event_id
        });
        assert_eq!(BTreeSet::from(events).len(), 3);
    }
}
