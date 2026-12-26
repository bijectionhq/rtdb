#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reaction_debt_step;

use std::collections::{BTreeMap, btree_map::Entry};

use rtdb_history::row_deadline::{RowAddress, RowRange, Slots, row_prefix};
use rtdb_log::deadline::RowDeadlineRoots;
use rtdb_store::value_envelope::{decode_value, encode_value};
use rtdb_typed::submit::reaction::{
    ReactionDebt, ReactionDebtAddress, ReactionDebtChange, ReactionDebtCounts, ReactionDebtSelection,
};
use rtdb_value::{
    error::{Anomaly, Kind, Result, UnavailableKind},
    index_key::{ordered_instant, split_instant},
};

use super::{KeyNamespace, ROW_DEADLINE_SLOT_FORMAT, RootRef, RowDeadlineIndex, TreeEdits, invalid, strictly_after};

const COUNTS_FORMAT: u32 = 1;

impl RowDeadlineIndex<'_> {
    /// Reads a count entry and, for armed debt, seeks to the first due for that exact place.
    pub async fn reaction_debt(&self, roots: RowDeadlineRoots, place: &ReactionDebtSelection) -> Result<ReactionDebt> {
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(ReactionDebt::default()); };
        let counts = self.debt_counts(&root, place).await?;
        if counts.is_none() && !self.debt_covered(&root).await?
            && self.enrollment_at(Some(&root), place.enrollment()).await?
                .is_some_and(|entry| entry.interest.table.table_ref() == place.ordinary().table)
        {
            return Err(Anomaly::from_code(Kind::Unavailable(UnavailableKind::Unavailable).code(),
                "Reaction debt projection has not been built for this deadline root"));
        }
        let counts = counts.unwrap_or_default();
        let earliest = if counts.has_armed() { self.first_armed_due(&root, place).await? } else { None };
        counts.observation(earliest).ok_or_else(|| invalid("Reaction debt counts disagree with the armed due index"))
    }

    async fn debt_counts(&self, root: &RootRef, place: &ReactionDebtSelection) -> Result<Option<ReactionDebtCounts>> {
        let key = counts_key(place);
        let rows = rtdb_cow_tree::scan(&self.pages, root, key.clone()..strictly_after(key), self.memory).await?;
        reaction_debt_step::count_index(rows.len()).and_then(|index| rows.get(index))
            .map(|row| decode_value(COUNTS_FORMAT, &row.value)).transpose()
    }

    async fn debt_covered(&self, root: &RootRef) -> Result<bool> {
        let key = KeyNamespace::ReactionDebt.key();
        let rows = rtdb_cow_tree::scan(&self.pages, root, key.clone()..strictly_after(key), self.memory).await?;
        Ok(reaction_debt_step::marker_present(rows.len()))
    }

    async fn first_armed_due(&self, root: &RootRef, place: &ReactionDebtSelection) -> Result<Option<i64>> {
        let prefix = due_prefix(place);
        let mut first = None;
        rtdb_cow_tree::visit_prefix(&self.pages, root, prefix.clone(), self.memory, |row| {
            let (at, _) = row.key.get(prefix.len()..).and_then(split_instant)
                .ok_or_else(|| invalid("Invalid reaction armed due key"))?;
            first = Some(at);
            Ok(false)
        }).await?;
        Ok(first)
    }

    /// Builds the projection once for a previously published root during custody recovery.
    pub async fn stage_reaction_debt_upgrade(&self, roots: RowDeadlineRoots) -> Result<RowDeadlineRoots> {
        let Some(root) = self.pages.root(roots.slots).await? else { return Ok(roots); };
        let covered = self.debt_covered(&root).await?;
        let enrollments = if covered { 0 } else { self.reaction_enrollments(roots).await?.len() };
        if !reaction_debt_step::needs_backfill(covered, enrollments) {
            return Ok(roots);
        }
        let mut edits = BTreeMap::new();
        let counts = self.backfill_debt(&root, &mut edits).await?;
        write_counts(counts, &mut edits)?;
        let slots = self.apply_slots(roots.slots, Some(&root), edits, None).await?;
        Ok(RowDeadlineRoots { slots, ..roots })
    }

    pub(super) async fn edit_reaction_debt(
        &self, base: Option<&RootRef>, changes: Vec<ReactionDebtChange>, upgrade: bool, edits: &mut TreeEdits,
    ) -> Result<()> {
        if reaction_debt_step::skip_edits(changes.len(), upgrade) { return Ok(()); }
        let covered = match base {
            Some(root) => self.debt_covered(root).await?,
            None => false,
        };
        let mut counts = self.initial_counts(base, covered, edits).await?;
        let saved = base.filter(|_| reaction_debt_step::read_saved(base.is_some(), covered));
        for change in changes {
            let count = match counts.entry(change.place.clone()) {
                Entry::Occupied(entry) => entry.into_mut(),
                Entry::Vacant(entry) => {
                    entry.insert(self.before_count(saved, &change.place).await?)
                }
            };
            apply_change(count, &change, edits)?;
        }
        write_counts(counts, edits)
    }

    async fn before_count(&self, saved: Option<&RootRef>, place: &ReactionDebtSelection) -> Result<ReactionDebtCounts> {
        match saved {
            Some(root) => Ok(self.debt_counts(root, place).await?.unwrap_or_default()),
            None => Ok(ReactionDebtCounts::default()),
        }
    }

    async fn initial_counts(
        &self, base: Option<&RootRef>, covered: bool, edits: &mut TreeEdits,
    ) -> Result<BTreeMap<ReactionDebtSelection, ReactionDebtCounts>> {
        match reaction_debt_step::seed_counts(base, covered) {
            None => Ok(BTreeMap::new()),
            Some(Some(root)) => self.backfill_debt(root, edits).await,
            Some(None) => {
                mark_debt_covered(edits);
                Ok(BTreeMap::new())
            }
        }
    }

    async fn backfill_debt(
        &self, root: &RootRef, edits: &mut BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    ) -> Result<BTreeMap<ReactionDebtSelection, ReactionDebtCounts>> {
        let mut counts = BTreeMap::new();
        let slots = RowRange { table: None, start: &[], end: None }.fired_keys();
        rtdb_cow_tree::visit(&self.pages, root, slots, self.memory, |row| {
            let (address, state): (RowAddress, Slots) = decode_value(ROW_DEADLINE_SLOT_FORMAT, &row.value)?;
            if row.key != row_prefix(&address) {
                return Err(invalid("The deadline slot differs from its address"));
            }
            if let Some(change) = ReactionDebtChange::between(&address, &Slots::default(), &state) {
                apply_change(counts.entry(change.place.clone()).or_default(), &change, edits)?;
            }
            Ok(true)
        }).await?;
        mark_debt_covered(edits);
        Ok(counts)
    }
}

pub(super) fn mark_debt_covered(edits: &mut BTreeMap<Vec<u8>, Option<Vec<u8>>>) {
    edits.insert(KeyNamespace::ReactionDebt.key(), Some(Vec::new()));
}

fn apply_change(
    counts: &mut ReactionDebtCounts, change: &ReactionDebtChange, edits: &mut BTreeMap<Vec<u8>, Option<Vec<u8>>>,
) -> Result<()> {
    *counts = counts.apply(change).ok_or_else(|| invalid("Invalid reaction debt count transition"))?;
    if let Some(at) = change.before_due() {
        edits.insert(due_key(change, at), None);
    }
    if let Some(at) = change.after_due() {
        edits.insert(due_key(change, at), Some(Vec::new()));
    }
    Ok(())
}

fn write_counts(
    counts: BTreeMap<ReactionDebtSelection, ReactionDebtCounts>, edits: &mut BTreeMap<Vec<u8>, Option<Vec<u8>>>,
) -> Result<()> {
    for (place, counts) in counts {
        let value = reaction_debt_step::store_count(counts.is_empty()).then(|| encode_value(COUNTS_FORMAT, &counts)).transpose()?;
        edits.insert(counts_key(&place), value);
    }
    Ok(())
}

fn place_key(place: &ReactionDebtSelection) -> Vec<u8> {
    KeyNamespace::ReactionDebt.retag(row_prefix(place.ordinary()))
}

fn counts_key(place: &ReactionDebtSelection) -> Vec<u8> {
    let mut key = place_key(place);
    key.push(reaction_debt_step::counts_suffix());
    key
}

fn due_prefix(place: &ReactionDebtSelection) -> Vec<u8> {
    let mut key = place_key(place);
    key.push(reaction_debt_step::due_suffix());
    key
}

fn due_key(change: &ReactionDebtChange, at: i64) -> Vec<u8> {
    let mut key = due_prefix(&change.place);
    key.extend_from_slice(&ordered_instant(at));
    match change.address {
        ReactionDebtAddress::Ordinary => key.push(0),
        ReactionDebtAddress::Keyed(generation, start) => {
            key.push(1);
            key.extend_from_slice(&generation.0.to_be_bytes());
            key.extend_from_slice(&start.to_be_bytes());
        }
    }
    key
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_history::row_deadline::{Armed, Edit, REACTION_PURPOSE, Slot};
    use crate::DeadlineStore;
    use rtdb_store::register::Db;
    use rtdb_typed::{model::TableName, submit::reaction::{ReactionAddress, ReactionInterest}};
    use rtdb_value::coord::Version;
    use uuid::Uuid;

    fn armed(at_micros: i64, event: u128) -> Slots {
        let armed = Armed { at_micros, event_id: Uuid::from_u128(event) };
        let mut slots = Slots::default();
        slots.insert_restored(REACTION_PURPOSE.to_owned(), armed, Slot::Armed(armed), 0);
        slots
    }

    fn tally(debt: ReactionDebt) -> (u64, u64, Option<i64>) {
        (debt.armed(), debt.fired(), debt.earliest_armed_at_micros())
    }

    #[tokio::test]
    async fn reaction_debt_tracks_each_slot_and_reveals_the_next_due_when_the_minimum_ends() {
        let objects = DeadlineStore::in_memory();
        let memory = MemoryBudget::new(1 << 22);
        let index = RowDeadlineIndex::new(&objects, &memory, "cell", Db(Uuid::from_u128(1)));
        let table = TableName::new("app", "jobs").unwrap().table_ref();
        let other_table = TableName::new("app", "other").unwrap().table_ref();
        let id = Uuid::from_u128(2);
        let selection = ReactionDebtSelection::new(table.clone(), b"a\0", id).unwrap();
        let address = ReactionAddress::new(table.clone(), b"a\0", id).unwrap();
        let ordinary = address.row().clone();
        let old = address.lane(Version(1), 0).row().clone();
        let current = address.lane(Version(2), 0).row().clone();
        let neighbor = ReactionAddress::new(table.clone(), b"a\0b", id).unwrap().lane(Version(1), 0);
        let unrelated = ReactionAddress::new(other_table, b"a\0", id).unwrap();
        let other_enrollment = ReactionAddress::new(table, b"a\0", Uuid::from_u128(3)).unwrap();
        let mut ordinary_slots = armed(20, 10);
        ordinary_slots.edit("other", Edit::Set { at_micros: 1 }, || Uuid::from_u128(20)).unwrap();
        let roots = index.stage_rows(RowDeadlineRoots::default(), BTreeMap::from([
            (ordinary.clone(), ordinary_slots),
            (old.clone(), armed(10, 11)),
            (current.clone(), armed(10, 12)),
            (neighbor.row().clone(), armed(2, 13)),
            (unrelated.row().clone(), armed(3, 14)),
            (other_enrollment.row().clone(), armed(4, 15)),
        ])).await.unwrap();
        assert_eq!(tally(index.reaction_debt(roots, &selection).await.unwrap()), (3, 0, Some(10)));

        let (fired, _) = index.stage_fire(roots, old.clone(), REACTION_PURPOSE, Uuid::from_u128(11), 10)
            .await.unwrap().unwrap();
        assert_eq!(tally(index.reaction_debt(fired, &selection).await.unwrap()), (2, 1, Some(10)));
        let moved = index.stage_rows(fired, BTreeMap::from([(current.clone(), armed(30, 16))])).await.unwrap();
        assert_eq!(tally(index.reaction_debt(moved, &selection).await.unwrap()), (2, 1, Some(20)));
        let retired = index.stage_rows(moved, BTreeMap::from([
            (ordinary, Slots::default()), (old, Slots::default()),
        ])).await.unwrap();
        assert_eq!(tally(index.reaction_debt(retired, &selection).await.unwrap()), (1, 0, Some(30)));
        let empty = index.stage_rows(retired, BTreeMap::from([(current, Slots::default())])).await.unwrap();
        assert_eq!(index.reaction_debt(empty, &selection).await.unwrap(), ReactionDebt::default());
        assert_eq!(tally(index.reaction_debt(roots, &selection).await.unwrap()), (3, 0, Some(10)));
    }

    #[tokio::test]
    async fn reaction_debt_refuses_uncovered_legacy_slots_then_backfills_once() {
        let objects = DeadlineStore::in_memory();
        let memory = MemoryBudget::new(1 << 22);
        let index = RowDeadlineIndex::new(&objects, &memory, "cell", Db(Uuid::from_u128(1)));
        let table = TableName::new("app", "jobs").unwrap();
        let id = Uuid::from_u128(2);
        let place = ReactionDebtSelection::new(table.table_ref(), b"place", id).unwrap();
        let other = ReactionDebtSelection::new(table.table_ref(), b"place", Uuid::from_u128(3)).unwrap();
        let interest = ReactionInterest::new(id, table, None, None).unwrap();
        let enrolled = index.stage_reaction_enroll(RowDeadlineRoots::default(), [1; 32], interest, Version(1)).await.unwrap();
        let row = place.ordinary();
        let root = index.pages.root(enrolled.slots).await.unwrap().unwrap();
        let slots = index.apply_slots(enrolled.slots, Some(&root), BTreeMap::from([
            (KeyNamespace::ReactionDebt.key(), None),
            (row_prefix(row), Some(encode_value(ROW_DEADLINE_SLOT_FORMAT, &(row, armed(5, 10))).unwrap())),
        ]), None).await.unwrap();
        let legacy = RowDeadlineRoots { slots, ..enrolled };
        let refusal = index.reaction_debt(legacy, &place).await.unwrap_err();
        assert_eq!(refusal.kind, Kind::Unavailable(UnavailableKind::Unavailable));
        assert_eq!(index.reaction_debt(legacy, &other).await.unwrap(), ReactionDebt::default());

        let upgraded = index.stage_reaction_debt_upgrade(legacy).await.unwrap();
        assert_eq!(tally(index.reaction_debt(upgraded, &place).await.unwrap()), (1, 0, Some(5)));
        assert_eq!(index.stage_reaction_debt_upgrade(upgraded).await.unwrap(), upgraded);
        let (fired, _) = index.stage_fire(legacy, row.clone(), REACTION_PURPOSE, Uuid::from_u128(10), 5)
            .await.unwrap().unwrap();
        assert_eq!(tally(index.reaction_debt(fired, &place).await.unwrap()), (0, 1, None));
    }
}
