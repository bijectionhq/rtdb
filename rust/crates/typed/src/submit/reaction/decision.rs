use std::collections::{BTreeMap, BTreeSet};

use rtdb_history::row_deadline::{Armed, REACTION_PURPOSE, Slots};
use rtdb_value::{
    coord::Version,
    error::{Anomaly, ConflictKind, FaultKind, IncorrectKind, Kind, Result},
    hash::Digest,
    id::TableRef,
    place::split_key,
};
use rtdb_domain::{
    cell::KeyHashRange,
};
use uuid::Uuid;

use super::{edits::{Does, first_within, lies_within, may_consume, may_edit}, enrolled::Enrolled, OwedWork, ReactionAddress, AdmittedInterest, ReactionInterest, ReactionLaneMutation, ReactionMutation, require_stock};
use crate::{changes::{LossReason, Lost, LostHistory, LostTo, lanes::{LaneCount, stale_layout}}, submit::Mutation};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decision_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decision_w31_step;

/// The bounded enrollment view at the owner predecessor, with its matching index.
#[derive(Clone, Default)]
pub struct ReactionRegistry {
    entries: BTreeMap<Uuid, AdmittedInterest>,
    interests: InterestIndex,
}

impl ReactionRegistry {
    pub fn from_enrollments(enrollments: impl IntoIterator<Item = AdmittedInterest>) -> Result<Self> {
        let mut entries = BTreeMap::new();
        for entry in enrollments {
            if entries.insert(entry.interest.id, entry).is_some() {
                return Err(invalid("A reaction interest id is enrolled twice"));
            }
        }
        let interests = InterestIndex::new(entries.values().map(|entry| entry.interest.clone()))?;
        Ok(Self { entries, interests })
    }

    pub fn is_empty(&self) -> bool { self.entries.is_empty() }

    pub fn enrollments(&self) -> impl Iterator<Item = &AdmittedInterest> { self.entries.values() }

    pub fn enrollment(&self, id: Uuid) -> Option<&AdmittedInterest> { self.entries.get(&id) }

    /// What an erase took from `tables` without a name, up to `through`: one loss for each enrollment that follows one of them,
    /// whatever places it selects. Nobody can say any more which places those are.
    pub fn unnamed_losses(&self, tables: &BTreeSet<TableRef>, through: Version) -> Vec<Lost> {
        self.entries.values().filter(|entry| tables.contains(&entry.interest.table.table_ref())).map(|entry| Lost {
            what: LostHistory { through, reason: LossReason::Erased },
            to: LostTo::Enrollment(entry.interest.id),
        }).collect()
    }

    /// Wakes whoever `lost` is told to. Its wake covers what is lost, so `decision` is that of the last version lost.
    pub fn tell(&self, lost: &Lost, decision: &mut ReactionDecision) -> Result<()> {
        if !decision_step::told_at_its_end(lost.what.through.0, decision.version().0) {
            return Err(invalid("A loss is told at the last version that it covers"));
        }
        let address = match &lost.to {
            LostTo::Lane(address) => address.clone(),
            LostTo::Enrollment(id) => {
                let entry = self.entries.get(id).ok_or_else(|| stale("The reaction enrollment is absent"))?;
                ReactionAddress::of_enrollment(entry.interest.table.table_ref(), *id).ok_or_else(invalid_key)?
            }
        };
        decision.observe(address);
        Ok(())
    }

    /// Judge the selected edits first, then match the owner's resolved changes in the resulting registry.
    pub fn decide(
        &self, at: Version, selected: Option<(Digest, &[Mutation])>,
        observe: impl FnOnce(&InterestIndex, &mut ReactionDecision) -> Result<()>,
    ) -> Result<ReactionDecision> {
        let mut decision = ReactionDecision::new(at);
        if let Some((principal, ops)) = selected {
            self.select_edits(principal, ops, &mut decision)?;
        }
        let registry = (!decision.enrollments.is_empty()).then(|| self.after(&decision.enrollments, at)).transpose()?;
        observe(&registry.as_ref().unwrap_or(self).interests, &mut decision)?;
        decision.registry = registry;
        Ok(decision)
    }

    fn select_edits(&self, principal: Digest, ops: &[Mutation], decision: &mut ReactionDecision) -> Result<()> {
        let mut selected = SelectedEdits::default();
        for edit in ops.iter().filter_map(|op| match op {
            Mutation::Reaction(edit) => Some(edit),
            _ => None,
        }) {
            edit.check()?;
            match edit {
                ReactionMutation::Enroll(_) | ReactionMutation::Withdraw { .. } | ReactionMutation::Repartition { .. } => {
                    selected.register(principal, edit, decision)?;
                }
                ReactionMutation::Advance { interest, place, event, through, lost: _ } => {
                    self.select_advance(principal, Advance { interest, place, event, through }, &mut selected, decision)?;
                }
                ReactionMutation::Lane(lane) => self.select_lane(principal, lane, &mut selected, decision)?,
            }
        }
        Ok(())
    }

    fn select_advance(
        &self, principal: Digest, edit: Advance<'_>, selected: &mut SelectedEdits<'_>, decision: &mut ReactionDecision,
    ) -> Result<()> {
        let Advance { interest, place, event, through } = edit;
        if !may_edit(Does::Advances, selected.registered.contains(interest), selected.advanced.contains(interest)) {
            return Err(invalid("A cursor cannot advance in an edit of its enrollment"));
        }
        selected.advanced.insert(*interest);
        let entry = self.entries.get(interest).ok_or_else(|| stale("The reaction enrollment is absent"))?;
        entry.require_principal(principal)?;
        // The check admits an empty place only for the loss of a whole enrollment, whatever that selects.
        let whole = place.is_empty();
        if decision_w31_step::needs_lane(whole, entry.interest.keyed().is_some()) {
            return Err(invalid("A keyed reaction requires a guarded lane advance"));
        }
        let admits = entry.interest.members.as_ref().map(|filter| filter.admits(place));
        if !lies_within(through.0, entry.enrolled_at.0, whole, decision_step::selects(admits)) {
            return Err(invalid("The cursor is outside its reaction enrollment"));
        }
        let table = entry.interest.table.table_ref();
        let address = if whole { ReactionAddress::of_enrollment(table, *interest) } else { ReactionAddress::new(table, place, *interest) }
            .ok_or_else(|| invalid("The cursor names an invalid custody address"))?;
        decision.consume(address, *event, *through)?;
        Ok(())
    }

    fn select_lane<'a>(
        &self, principal: Digest, edit: &'a ReactionLaneMutation, selected: &mut SelectedEdits<'a>, decision: &mut ReactionDecision,
    ) -> Result<()> {
        let id = edit.reaction;
        let lanes = Does::Lanes { again: !selected.places.insert((id, edit.place.as_slice())) };
        if !may_edit(lanes, selected.registered.contains(&id), selected.advanced.contains(&id)) {
            return Err(invalid("A commit edits a reaction place's lane partition once, under an existing enrollment"));
        }
        selected.advanced.insert(id);
        let enrollment = self.entries.get(&id).ok_or_else(|| stale("The reaction enrollment is absent"))?;
        enrollment.require_principal(principal)?;
        let admits = enrollment.interest.members.as_ref().map(|members| members.admits(&edit.place));
        if !decision_w31_step::is_inside_keyed(enrollment.interest.keyed().is_some(), admits) {
            return Err(invalid("The lane edit is outside its keyed enrollment"));
        }
        let (guard, _) = edit.commit.firing();
        if !decision_w31_step::layout_stands(enrollment.layout().map(|layout| layout.generation.0), guard.layout_generation.0) {
            return Err(stale_layout());
        }
        let address = ReactionAddress::new(enrollment.interest.table.table_ref(), &edit.place, id)
            .ok_or_else(|| invalid("The lane edit names an invalid custody address"))?;
        decision.lane_edits.push((address, principal, edit.clone()));
        Ok(())
    }
}

/// The fields of a cursor's advance that its enrollment judges.
struct Advance<'a> {
    interest: &'a Uuid,
    place: &'a [u8],
    event: &'a Uuid,
    through: &'a Version,
}

/// What the reaction edits of one submission touched so far.
#[derive(Default)]
struct SelectedEdits<'a> {
    registered: BTreeSet<Uuid>,
    advanced: BTreeSet<Uuid>,
    /// The places whose lanes were edited.
    places: BTreeSet<(Uuid, &'a [u8])>,
}

impl SelectedEdits<'_> {
    /// Notes an edit of an enrollment itself, which a submission makes once.
    fn register(&mut self, principal: Digest, edit: &ReactionMutation, decision: &mut ReactionDecision) -> Result<()> {
        let id = edit.id();
        if !may_edit(Does::Registers, self.registered.contains(&id), self.advanced.contains(&id)) {
            return Err(invalid("The submission edits the same reaction enrollment twice"));
        }
        self.registered.insert(id);
        decision.enrollments.extend(EnrollmentEdit::of(principal, edit));
        Ok(())
    }
}

/// The enrollments as the edits of one decision leave them, and how many each owner has.
struct EditedEntries {
    entries: BTreeMap<Uuid, AdmittedInterest>,
    stock: BTreeMap<Digest, u32>,
    at: Version,
}

impl EditedEntries {
    fn of(entries: &BTreeMap<Uuid, AdmittedInterest>, at: Version) -> Self {
        let mut stock = BTreeMap::<Digest, u32>::new();
        for entry in entries.values() {
            *stock.entry(entry.principal).or_default() += 1;
        }
        Self { entries: entries.clone(), stock, at }
    }

    fn edit(&mut self, edits: &[EnrollmentEdit]) -> Result<()> {
        for edit in edits {
            match edit {
                EnrollmentEdit::Enroll { principal, interest } => self.enroll(principal, interest)?,
                EnrollmentEdit::Repartition { principal, id, expected_generation, lane_count } => {
                    let entry = self.entries.get_mut(id).ok_or_else(|| stale("The reaction enrollment is absent"))?;
                    entry.repartition(*principal, *expected_generation, *lane_count, self.at)?;
                }
                EnrollmentEdit::Withdraw { principal, id, owed: _ } => self.withdraw(principal, id)?,
            }
        }
        Ok(())
    }

    fn enroll(&mut self, principal: &Digest, interest: &ReactionInterest) -> Result<()> {
        let Self { entries, stock, at } = self;
        let at = *at;
        if let Some(entry) = entries.get(&interest.id) {
            entry.check_retry(*principal, interest)?;
            return Ok(());
        }
        let stock = stock.entry(*principal).or_default();
        require_stock(*stock, entries.len() as u32)?;
        entries.insert(interest.id, AdmittedInterest::new(*principal, interest.clone(), at));
        *stock += 1;
        Ok(())
    }

    fn withdraw(&mut self, principal: &Digest, id: &Uuid) -> Result<()> {
        let Self { entries, stock, .. } = self;
        if let Some(entry) = entries.get(id) {
            entry.require_principal(*principal)?;
            entries.remove(id);
            *stock.entry(*principal).or_default() -= 1;
        }
        Ok(())
    }
}

impl ReactionRegistry {
    fn after(&self, edits: &[EnrollmentEdit], at: Version) -> Result<Self> {
        let mut edited = EditedEntries::of(&self.entries, at);
        edited.edit(edits)?;
        let entries = edited.entries;
        Self::from_enrollments(entries.into_values())
    }
}

/// One owner's decision at a version, ready to settle with its rows and receipt.
pub struct ReactionDecision {
    version: Version,
    slots: BTreeMap<ReactionAddress, ReactionSlotEdit>,
    enrollments: Vec<EnrollmentEdit>,
    registry: Option<ReactionRegistry>,
    lane_edits: Vec<(ReactionAddress, Digest, ReactionLaneMutation)>,
}

pub enum EnrollmentEdit {
    Enroll { principal: Digest, interest: ReactionInterest },
    /// Whoever ends the enrollment's slots judges `owed` against them first ([`OwedWork::admit`]).
    Withdraw { principal: Digest, id: Uuid, owed: OwedWork },
    Repartition { principal: Digest, id: Uuid, expected_generation: Version, lane_count: LaneCount },
}

impl EnrollmentEdit {
    /// What an edit of a submission does with an enrollment itself. `None` for one that only moves a cursor.
    fn of(principal: Digest, edit: &ReactionMutation) -> Option<Self> {
        match edit {
            ReactionMutation::Enroll(interest) => Some(Self::Enroll { principal, interest: interest.clone() }),
            ReactionMutation::Withdraw { id, owed } => Some(Self::Withdraw { principal, id: *id, owed: *owed }),
            ReactionMutation::Repartition { id, expected_generation, lane_count } => Some(Self::Repartition {
                principal, id: *id, expected_generation: *expected_generation, lane_count: *lane_count,
            }),
            ReactionMutation::Advance { .. } | ReactionMutation::Lane(_) => None,
        }
    }
}

pub struct ReactionSlotEdit {
    observed: bool,
    consumed: Option<(Uuid, Version)>,
    next_event: Uuid,
    /// The slot is that of a whole enrollment, which holds a loss and no changes.
    whole: bool,
}

impl ReactionDecision {
    pub fn new(version: Version) -> Self {
        Self { version, slots: BTreeMap::new(), enrollments: Vec::new(), registry: None, lane_edits: Vec::new() }
    }

    pub fn version(&self) -> Version { self.version }
    pub fn slots(&self) -> &BTreeMap<ReactionAddress, ReactionSlotEdit> { &self.slots }
    pub fn enrollments(&self) -> &[EnrollmentEdit] { &self.enrollments }
    pub fn lane_edits(&self) -> &[(ReactionAddress, Digest, ReactionLaneMutation)] { &self.lane_edits }
    pub fn registry(&self) -> Option<&ReactionRegistry> { self.registry.as_ref() }
    pub fn into_registry(self) -> Option<ReactionRegistry> { self.registry }
    pub fn edit_enrollment(&mut self, edit: EnrollmentEdit) { self.enrollments.push(edit); }

    fn edit(&mut self, address: ReactionAddress) -> &mut ReactionSlotEdit {
        let next_event = address.wake_event(self.version);
        let whole = ReactionAddress::is_of_enrollment(&address.row().row_key);
        self.slots.entry(address).or_insert_with(|| ReactionSlotEdit {
            observed: false, consumed: None, next_event, whole,
        })
    }

    pub fn observe(&mut self, address: ReactionAddress) { self.edit(address).observed = true; }

    pub fn consume(&mut self, address: ReactionAddress, event: Uuid, through: Version) -> Result<()> {
        if !may_consume(!event.is_nil(), through.0, self.version.0) {
            return Err(invalid("The reaction cursor must name an event and a position before its commit"));
        }
        let version = self.version;
        let next_event = super::deterministic_reaction_event_id(
            b"rtdb/reaction-consume/v1\0",
            version,
            address.row(),
            event,
        );
        let edit = self.edit(address);
        if edit.consumed.is_some() {
            return Err(invalid("The commit advances the same reaction cursor twice"));
        }
        edit.consumed = Some((event, through));
        edit.next_event = next_event;
        Ok(())
    }
}

impl ReactionSlotEdit {
    /// The exact pending event this edit consumes and the cursor it consumes through.
    pub fn consumed(&self) -> Option<(Uuid, Version)> { self.consumed }

    /// Whether this edit observes a matching commit at its version.
    pub fn observed(&self) -> bool { self.observed }

    pub fn apply(&self, version: Version, slots: &mut Slots) -> Result<Option<Armed>> {
        let mut armed = None;
        if self.observed {
            armed = slots.observe_reaction(version.0, || self.next_event)
                .map_err(|error| invalid(format!("The reaction wake could not be set: {error:?}")))?;
        }
        if self.whole { self.require_settled(slots)?; }
        if let Some((event, through)) = self.consumed {
            armed = slots.consume_reaction(event, through.0, || self.next_event)
                .map_err(|error| stale(format!("The pending reaction wake could not be consumed: {error:?}")))?;
        }
        Ok(armed)
    }

    /// Refuses to settle the loss of an enrollment with anything but exactly what is owed. A stale event is refused as for any
    /// other wake.
    fn require_settled(&self, slots: &Slots) -> Result<()> {
        let Some((event, through)) = self.consumed else { return Ok(()) };
        if !decision_step::is_awaited(slots.get(REACTION_PURPOSE).map(|slot| slot.is_pending_event(event))) { return Ok(()); }
        LostHistory::owed_by_enrollment(slots).map_or(Ok(()), |owed| owed.require_settled_by(through))
    }
}

/// Table-local interests sorted so a sweep visits each affected member and interest once.
#[derive(Clone, Default)]
pub struct InterestIndex(BTreeMap<TableRef, TableInterests>);

#[derive(Clone, Default)]
struct TableInterests {
    ordered: Vec<ReactionInterest>,
    enrolled: Enrolled,
    ranged: bool,
}

/// The changed rows by table and place: the interests of the table, and the hashes that their ranges need.
type Groups<'i, 'a> = BTreeMap<(&'a TableRef, &'a [u8]), (&'i TableInterests, Vec<u32>)>;

impl InterestIndex {
    pub fn new(enrollments: impl IntoIterator<Item = ReactionInterest>) -> Result<Self> {
        Self::from_admitted(enrollments.into_iter().map(|interest| (interest, None)))
    }

    /// A shard may already hold a durable enrollment while appending a frame ordered before it.
    pub fn from_admitted(enrollments: impl IntoIterator<Item = (ReactionInterest, Option<Version>)>) -> Result<Self> {
        let mut ids = BTreeSet::new();
        let mut tables = BTreeMap::<_, TableInterests>::new();
        for (interest, enrolled_at) in enrollments {
            interest.check()?;
            if !ids.insert(interest.id) { return Err(invalid("A reaction interest id is enrolled twice")); }
            if interest.keyed().is_some() { continue; }
            let table = tables.entry(interest.table.table_ref()).or_default();
            if let Some(enrolled_at) = enrolled_at { table.enrolled.note(interest.id.into(), enrolled_at); }
            table.ranged = decision_w31_step::has_range(table.ranged, interest.range.is_some());
            table.ordered.push(interest);
        }
        for table in tables.values_mut() {
            table.ordered.sort_unstable_by_key(|interest| (decision_step::sweep_start(interest.range.map(KeyHashRange::start)), interest.id));
        }
        Ok(Self(tables))
    }

    pub fn is_empty(&self) -> bool { self.0.is_empty() }

    pub fn observe<'a>(
        &self, decision: &mut ReactionDecision, rows: impl IntoIterator<Item = (&'a TableRef, &'a [u8])>,
        hash: impl Fn(&TableRef, &[u8]) -> u32,
    ) -> Result<()> {
        if self.is_empty() { return Ok(()); }
        Self::sweep(self.grouped(rows, hash)?, decision)
    }

    fn grouped<'a>(
        &self, rows: impl IntoIterator<Item = (&'a TableRef, &'a [u8])>, hash: impl Fn(&TableRef, &[u8]) -> u32,
    ) -> Result<Groups<'_, 'a>> {
        let mut groups = Groups::new();
        for (table, key) in rows {
            let Some(interests) = self.0.get(table) else { continue; };
            let (place, _) = split_key(key).ok_or_else(invalid_key)?;
            let (_, hashes) = groups.entry((table, place)).or_insert_with(|| (interests, Vec::new()));
            if interests.ranged { hashes.push(hash(table, key)); }
        }
        Ok(groups)
    }

    /// Observes each group once for each interest that meets it.
    fn sweep(groups: Groups<'_, '_>, decision: &mut ReactionDecision) -> Result<()> {
        let at = decision.version();
        for ((table, place), (interests, mut hashes)) in groups {
            hashes.sort_unstable();
            let mut next = 0;
            for interest in &interests.ordered {
                if interests.enrolled.precedes(&interest.id.into(), at) { continue; }
                if interest.members.as_ref().is_some_and(|members| !members.admits(place)) { continue; }
                if let Some(range) = interest.range {
                    let (at, met) = first_within(&hashes, next, range.start(), range.end());
                    next = at;
                    if !met { continue; }
                }
                let address = ReactionAddress::new(table.clone(), place, interest.id).ok_or_else(invalid_key)?;
                decision.observe(address);
            }
        }
        Ok(())
    }

    /// Observes an erase that removed samples of `places` and names no more than the place, so a range decides nothing.
    pub fn observe_places<'a>(
        &self, decision: &mut ReactionDecision, places: impl IntoIterator<Item = (&'a TableRef, &'a [u8])>,
    ) -> Result<()> {
        let at = decision.version();
        for (table, place) in places {
            let Some(interests) = self.0.get(table) else { continue; };
            for interest in &interests.ordered {
                let admits = interest.members.as_ref().map(|members| members.admits(place));
                if !decision_step::sees_change(interests.enrolled.precedes(&interest.id.into(), at), admits) { continue; }
                decision.observe(ReactionAddress::new(table.clone(), place, interest.id).ok_or_else(invalid_key)?);
            }
        }
        Ok(())
    }
}

fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), message)
}

fn stale(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(Kind::Conflict(ConflictKind::Conflict).code(), message)
}

fn invalid_key() -> Anomaly {
    Anomaly::from_code(Kind::Fault(FaultKind::Internal).code(), "A resolved reaction row has an invalid typed storage key")
}
