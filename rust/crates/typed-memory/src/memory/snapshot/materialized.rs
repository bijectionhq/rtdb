//! What a materialized checkpoint keeps of a cut: of each row the versions that a reader or an erase can still find.

use rtdb_index::section::SignedEntry;

use super::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod materialized_w41_step;

/// A cut and what the checkpoint keeps of it.
pub(super) struct Kept {
    cut: Arc<Entry>,
    pub(super) entry: Entry,
}

impl Kept {
    /// Keeps `cut`. What it shares with the cut of `prior` stays shared, and is not judged again.
    pub(super) fn of(prior: Option<&Self>, cut: &Arc<Entry>) -> Self {
        let before = |name: &TableName| prior.and_then(|prior| prior.cut.state.tables.get(name).zip(prior.entry.state.tables.get(name)));
        let tables: imbl::OrdMap<TableName, Arc<Table>> = cut.state.tables.iter().map(|(name, table)| (name.clone(), match before(name) {
            Some((held, kept)) if Arc::ptr_eq(held, table) => Arc::clone(kept),
            before => Arc::new(kept_table(before, table)),
        })).collect();
        let keeps = |entry: &SignedEntry|
            snapshot_step::posting_kept(false, tables.values().any(|table| table.version_keys.contains_key(&entry.version)));
        let sections = cut.state.sections.iter().map(|(key, section)| {
            (key.clone(), if section.entries().all(keeps) { section.clone() } else { section.retaining(keeps) })
        }).collect();
        let state = State { tables, sections, ..State::clone(&cut.state) };
        Self { entry: Entry { state: Arc::new(state), ..Entry::clone(cut) }, cut: Arc::clone(cut) }
    }
}

fn kept_table(before: Option<(&Arc<Table>, &Arc<Table>)>, table: &Table) -> Table {
    let mut next = Table::new(table.def.clone(), table.defined_at, table.visibility.clone(), table.generation);
    let none = RowMap::default();
    let mut held = &none;
    if let Some((cut, kept)) = before {
        held = &cut.rows;
        (next.rows, next.unit_keys, next.version_keys) = (kept.rows.clone(), kept.unit_keys.clone(), kept.version_keys.clone());
    }
    for item in held.diff(&table.rows) {
        match item {
            imbl::ordmap::DiffItem::Add(key, events) | imbl::ordmap::DiffItem::Update { new: (key, events), .. } => {
                let fresh = next.turn_row(key, kept_events(events), 0);
                debug_assert!(fresh, "a version belongs to one row");
            }
            imbl::ordmap::DiffItem::Remove(key, _) => next.forget(key),
        }
    }
    next.place_directory = table.place_directory.clone();
    next.stats = table.stats.clone();
    next
}

/// Keep every winning slice, including tombstones. Place census also observes the first
/// and last assertion for each independently erasable set of postings at a row.
fn kept_versions(events: &EventList) -> BTreeSet<VersionId> {
    let mut keep: BTreeSet<_> = visible_slices_of(events).map(|(_, event)| event.version).collect();
    let mut extents = BTreeMap::new();
    let mut deletes = BTreeSet::new();
    for event in events {
        if let Some(row) = event.row() {
            let extent = extents.entry((&row.units, row.valid.from)).or_insert((event.version, event.version));
            extent.1 = event.version;
        } else if let EventOperation::Delete(units) = &event.operation {
            if materialized_w41_step::is_delete_kept(units.len(), deletes.insert(units)) { keep.insert(event.version); }
        }
    }
    for (first, last) in extents.into_values() { keep.extend([first, last]); }
    keep
}

/// The versions of a row without those that neither a reader nor an erase can find.
fn kept_events(events: &EventList) -> EventList {
    let keep = kept_versions(events);
    let gone: BTreeSet<_> = events.iter().enumerate().filter(|(_, event)| !keep.contains(&event.version)).map(|(index, _)| index).collect();
    if gone.is_empty() { events.clone() } else { events.without(&gone) }
}
