//! What still names an erased row, and when it goes.
//!
//! An erase takes the content of a row at once. The key stays in the row history of each cut, and in the feed and the erased
//! addresses of the commit that erased it, because a reader of an older cut has to learn that the row is gone. It goes when
//! that commit is told to nobody any more.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_typed::{changes::ChangeAction, model::TableName};
use rtdb_value::coord::{DatabaseId, Version};

use super::{Entry, EventList, EventOperation, MemoryDatabase, MemoryReceipt, RetainedReceipt, State, Table, purge::Family, retention_step};

pub(super) type Cuts = imbl::OrdMap<u64, Arc<Entry>>;

/// The first version whose changes are still told. The commit at the floor is told to nobody once its feed is empty.
pub(super) fn first_told(cuts: &Cuts) -> u64 {
    let (floor, entry) = cuts.get_min().expect("a database retains a cut");
    retention_step::first_told_version(*floor, entry.feed.is_empty(), entry.erased.by_table.is_empty())
}

impl EventList {
    /// Whether the history shows no image and has no change from `told` on. A history of deletes alone stays while one of
    /// them carries units, because an erase finds it by them.
    fn ended(&self, told: u64) -> bool {
        let all_before = self.iter().all(|event| event.row().is_none() && event.at < told);
        let has_terminal = self.iter().any(|event| match &event.operation {
            EventOperation::Erased => true,
            EventOperation::Delete(units) => units.is_empty(),
            EventOperation::Put(_) => false,
        });
        retention_step::event_list_ended(all_before, has_terminal)
    }
}

impl Table {
    /// Takes the row at `key` and every entry that finds it out of the cut.
    fn forget(&mut self, key: &[u8]) {
        let Some(events) = self.rows.remove(key) else { return };
        for event in &events {
            self.version_keys.remove(&event.version);
            for unit in event.units().into_iter().flatten() {
                self.unit_keys.remove(&rtdb_typed::seek::units_key(unit, key));
            }
        }
        let Some((place, _)) = rtdb_value::place::split_key(key) else { return };
        let range = rtdb_typed::seek::place_rows(place);
        let next = self.rows.range::<Vec<u8>, _>(&range.0..).next();
        if next.is_none_or(|(held, _)| !rtdb_value::index_key::KeySpan::of(&range).reaches(held)) {
            self.place_directory.remove(&rtdb_typed::seek::places_key(place));
        }
    }
}

impl State {
    /// Takes the expiry entries of `keys` out of the cut.
    fn forget_expiries(&mut self, table: &TableName, keys: &BTreeSet<Vec<u8>>) {
        let Some(held) = self.expiries_by_table.get_mut(table) else { return };
        let ended: Vec<_> = held.iter().filter(|(_, key)| keys.contains(key)).cloned().collect();
        for entry in &ended { held.remove(entry); }
        if held.is_empty() { self.expiries_by_table.remove(table); }
        for (expires, key) in ended { self.expiries.remove(&(expires, table.clone(), key)); }
    }
}

/// Rows that can have ended, by table.
#[derive(Default)]
pub(super) struct EndedRows(BTreeMap<TableName, BTreeSet<Vec<u8>>>);

impl EndedRows {
    /// Every row that has ended at the floor of `cuts`.
    pub(super) fn at_floor(cuts: &Cuts) -> Self {
        let told = first_told(cuts);
        let (_, floor) = cuts.get_min().expect("a database retains a cut");
        Self(floor.state.tables.iter().map(|(name, table)| {
            (name.clone(), table.rows.iter().filter(|(_, events)| events.ended(told)).map(|(key, _)| key.clone()).collect())
        }).collect())
    }

    /// Notes the rows that the commit of `entry` erased or deleted. Its entry is about to go.
    pub(super) fn note(&mut self, entry: &Entry) {
        for (table, addresses) in &entry.erased.by_table {
            self.0.entry(table.clone()).or_default().extend(addresses.iter().map(|(key, _)| key.clone()));
        }
        for event in entry.feed.iter() {
            if !matches!(event.change.action, ChangeAction::Delete | ChangeAction::Erased) { continue; }
            self.0.entry(event.change.table.clone()).or_default()
                .insert(rtdb_value::place::row_key(&event.change.place, &event.change.id));
        }
    }

    /// Ends the telling of the commit at the floor, whose cut stays, and returns the entry as it was.
    pub(super) fn end_floor_commit(&mut self, cuts: &mut Cuts) -> Arc<Entry> {
        let (&floor, told) = cuts.get_min().map(|(floor, entry)| (floor, Arc::clone(entry))).expect("a database retains a cut");
        self.note(&told);
        let entry = Arc::make_mut(cuts.get_mut(&floor).expect("the floor is a retained cut"));
        entry.feed = Arc::default();
        entry.erased = super::ErasedAddresses::default();
        told
    }

    fn remove_still_named(&mut self, cuts: &Cuts) {
        for entry in cuts.values() {
            for (table, addresses) in &entry.erased.by_table {
                if let Some(keys) = self.0.get_mut(table) {
                    for (key, _) in addresses { keys.remove(key); }
                }
            }
        }
    }

    fn prune_active_candidates(&mut self, cuts: &Cuts, told: u64) {
        self.remove_still_named(cuts);
        let floor = Arc::clone(cuts.get_min().map(|(_, entry)| &entry.state).expect("a database retains a cut"));
        for (name, keys) in &mut self.0 {
            let table = floor.tables.get(name);
            keys.retain(|key| table.and_then(|table| table.rows.get(key)).is_some_and(|events| events.ended(told)));
        }
        self.0.retain(|_, keys| !keys.is_empty());
    }

    fn rewrite_cut_table(
        name: &TableName, keys: &BTreeSet<Vec<u8>>, held: &Arc<Table>, told: u64,
        shared: &mut BTreeMap<TableName, (Arc<Table>, Arc<Table>)>,
    ) -> Option<Arc<Table>> {
        if let Some((before, after)) = shared.get(name) && Arc::ptr_eq(before, held) {
            return Some(Arc::clone(after));
        }
        let ended: Vec<_> = keys.iter().filter(|key| held.rows.get(key).is_some_and(|events| events.ended(told))).collect();
        if ended.is_empty() { return None; }
        let mut table = held.as_ref().clone();
        for key in ended { table.forget(key); }
        let table = Arc::new(table);
        shared.insert(name.clone(), (Arc::clone(held), Arc::clone(&table)));
        Some(table)
    }

    fn drop_from_cut(
        &self, entry: &mut Arc<Entry>, told: u64, shared: &mut BTreeMap<TableName, (Arc<Table>, Arc<Table>)>,
    ) -> bool {
        let mut tables = Vec::new();
        for (name, keys) in &self.0 {
            if let Some(held) = entry.state.tables.get(name)
                && let Some(updated) = Self::rewrite_cut_table(name, keys, held, told, shared)
            {
                tables.push((name.clone(), updated));
            }
        }
        if tables.is_empty() { return false; }
        let state = Arc::make_mut(&mut Arc::make_mut(entry).state);
        for (name, table) in tables {
            let gone: BTreeSet<_> = self.0[&name].iter().filter(|key| table.rows.get(key).is_none()).cloned().collect();
            state.forget_expiries(&name, &gone);
            state.tables.insert(name, table);
        }
        true
    }

    /// Takes the rows that ended out of every cut, and returns the cuts that it changed. A row that a retained commit still
    /// names as erased stays until that commit is told to nobody. A row with a standing image, or with a change that is still
    /// told, stays too: another write names its key.
    pub(super) fn drop_from(mut self, cuts: &mut Cuts) -> Vec<u64> {
        let told = first_told(cuts);
        self.prune_active_candidates(cuts, told);
        if self.0.is_empty() { return Vec::new(); }
        // Neighbouring cuts share a table that no commit between them changed, and they go on sharing it.
        let mut shared = BTreeMap::<TableName, (Arc<Table>, Arc<Table>)>::new();
        let mut changed = Vec::new();
        for at in cuts.keys().copied().collect::<Vec<_>>() {
            let entry = cuts.get_mut(&at).expect("a retained cut exists");
            if self.drop_from_cut(entry, told, &mut shared) {
                changed.push(at);
            }
        }
        changed
    }
}

impl MemoryDatabase {
    /// Drops the keys of the erased rows that no retained commit tells of any more, and settles the erases that waited for it.
    /// `ended` names the rows of the commits that went.
    pub(super) fn drop_erased_keys(&mut self, family: &mut Family, mut ended: EndedRows) {
        let own = DatabaseId(self.id);
        let floor = self.retention.floor;
        let should_end = retention_step::should_end_floor_commit(
            family.names_keys_at(own, Version(floor)),
            self.retention.tells_no_more(floor, self.state.reaction_frontier()),
        );
        if should_end {
            let told = ended.end_floor_commit(&mut self.history);
            self.keyed_history.forget(floor, &told.feed, &self.row_iids);
            // The member's view of the cut goes with the old entry.
            if let Some(member) = &self.member { member.remember(floor, &self.history[&floor]); }
        }
        for at in ended.drop_from(&mut self.history) {
            if let Some(member) = &self.member { member.remember(at, &self.history[&at]); }
        }
        self.state = Arc::clone(&self.history[&self.head].state);
        let now = self.state.time.max(self.retention.witnessed_lower());
        family.release_keys(own, first_told(&self.history), now);
    }

    /// Forgets the answer of each receipt that an erase covers, which can name the key of a row. It is read as redacted from
    /// the erase on.
    pub(super) fn redact_receipts(&mut self, family: &Family) {
        let own = DatabaseId(self.id);
        let closed = family.closed_units(own);
        let covered: Vec<_> = self.receipts.iter().filter(|(_, receipt)| {
            matches!(receipt, MemoryReceipt::Comparable { .. }) && matches!(
                receipt.read(&closed, |folded, since| family.reached_since(own, folded, since)), RetainedReceipt::Redacted { .. })
        }).map(|(key, receipt)| (key.clone(), receipt.position())).collect();
        for (key, position) in covered { self.receipts.insert(key, MemoryReceipt::Redacted { position }); }
    }
}
