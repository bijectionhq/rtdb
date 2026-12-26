//! Which events of a table a filtered fork takes.
//!
//! A filter names data tables. The index tables beside a typed one hold one entry for each unit, expiry and change of a row,
//! and one for each place. A child without them would find no row by unit, sweep no inherited expiry and see no member of a
//! place family, and would say nothing. So it takes the entries of exactly the rows it takes.

use rtdb_typed::{model::TableName, seek::{Index, ROW_CELL, places_key}};
use rtdb_value::place::split_key;

use super::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod selection_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod versions;
use versions::PlaceVersions;

/// The oldest put that a fork selected at one place.
#[derive(Clone, Debug)]
struct FirstPut {
    at: Timestamp,
    /// The storage key of the row it wrote.
    row: Vec<u8>,
}

/// The places of the rows a filter selects, by the `places` index and the entry that stands for each. They come from the
/// selected rows and not from the entries: a place keeps one entry for all its rows, and the versions of it that are left may
/// name only rows that the filter excludes.
#[derive(Clone, Debug, Default)]
pub struct SelectedPlaces(BTreeMap<TableRef, BTreeMap<Vec<u8>, FirstPut>>);

impl SelectedPlaces {
    /// Adds the place of every put in `rows`, one table's selected rows.
    pub fn add_rows(&mut self, rows: &LiveTable) -> Result<()> {
        let table = rows.table();
        let Some(name) = TableName::new(&table.schema, &table.table) else { return Ok(()) };
        let places = self.0.entry(Index::Places.of(&name)).or_default();
        for row in rows.ordered_events()? {
            let event = row.source.event()?;
            let StoredOperation::Put(cells) = &event.operation else { continue };
            let Some(key) = binary_cell(cells.get("_id")) else { continue };
            let Some((place, _)) = split_key(key) else { continue };
            let entry = places_key(place);
            if selection_step::precedes(places.get(&entry).map(|first| first.at.0), event.system_from.0) {
                places.insert(entry, FirstPut { at: event.system_from, row: key.to_vec() });
            }
        }
        Ok(())
    }
}

/// What a filtered fork's read of one table selects by.
#[derive(Clone, Copy)]
pub(super) struct Filtered<'a> {
    pub(super) filter: &'a ForkFilter,
    /// The labels that the batch times keep.
    pub(super) labels: &'a SelectedLabels,
    /// The places of the rows selected so far.
    pub(super) places: &'a SelectedPlaces,
}

/// One `places` entry: the put that stands for it and its versions seen so far.
#[derive(Clone, Debug)]
struct PlaceEntry<'a> {
    first: Option<&'a FirstPut>,
    seen: PlaceVersions,
}

impl<'a> PlaceEntry<'a> {
    fn unseen(first: Option<&'a FirstPut>) -> Self { Self { first, seen: PlaceVersions::unseen(first.map(|first| first.at)) } }
}

enum Kind<'a> {
    /// The typed definitions. A selected typed table needs its own to serve and accept rows.
    Definitions,
    Rows,
    /// The entries of an index of the data table, each with the row it names.
    Entries(Index, TableRef),
    /// The place entries of the data table.
    Places(TableRef, Option<&'a BTreeMap<Vec<u8>, FirstPut>>),
}

/// The choice of one table's events under a filter.
pub(super) struct Selector<'a> {
    filter: &'a ForkFilter,
    table: &'a TableRef,
    kind: Kind<'a>,
    places: BTreeMap<Iid, PlaceEntry<'a>>,
}

impl<'a> Selector<'a> {
    pub(super) fn of(filtered: Filtered<'a>, table: &'a TableRef) -> Self {
        let kind = if *table == crate::typed_definition::definitions() {
            Kind::Definitions
        } else {
            match Index::named(table) {
                None => Kind::Rows,
                Some((Index::Places, name)) => Kind::Places(name.table_ref(), filtered.places.0.get(table)),
                Some((index, name)) => Kind::Entries(index, name.table_ref()),
            }
        };
        Self { filter: filtered.filter, table, kind, places: BTreeMap::new() }
    }

    /// The cells the choice reads.
    pub(super) fn columns(&self) -> Vec<String> {
        let columns: &[&str] = match self.kind {
            Kind::Definitions => &[crate::typed_definition::DEFINITION_CELL],
            Kind::Rows | Kind::Entries(..) => &["_id"],
            Kind::Places(..) => &["_id", ROW_CELL],
        };
        columns.iter().map(|column| (*column).to_owned()).collect()
    }

    /// Whether every put has to be seen, and not only one that selects its row.
    pub(super) fn weighs_versions(&self) -> bool { self.placed().is_some() }

    /// The data table whose places this table's entries are of.
    fn placed(&self) -> Option<&TableRef> {
        match &self.kind {
            Kind::Places(data, _) => Some(data),
            Kind::Definitions | Kind::Rows | Kind::Entries(..) => None,
        }
    }

    /// Whether the put `event` selects its row or entry.
    pub(super) fn selects(&mut self, event: &StoredEvent) -> Result<bool> {
        let StoredOperation::Put(cells) = &event.operation else { return Ok(false) };
        let key = binary_cell(cells.get("_id"));
        Ok(match &self.kind {
            Kind::Definitions => {
                let defined = crate::typed_definition::decode_definition(cells)?.def.table.table_ref();
                self.filter.entries().iter().any(|entry| entry.table == defined)
            }
            Kind::Rows => key.is_some_and(|key| self.filter.contains(self.table, key)),
            Kind::Entries(index, data) => key.and_then(|key| index.row_of(key)).is_some_and(|row| self.filter.contains(data, &row)),
            Kind::Places(data, first) => {
                let named = names_selected(self.filter, data, event);
                let first = key.and_then(|key| first.and_then(|first| first.get(key)));
                weigh_place(&mut self.places, event, named, first)
            }
        })
    }

    /// Whether the fork takes `event`, a version of a selected row or entry.
    pub(super) fn takes(&self, event: &StoredEvent) -> bool {
        selection_step::takes_version(self.placed().map(|data| {
            self.places.get(&event.iid)
                .is_some_and(|entry| entry.seen.takes(event.system_from, names_selected(self.filter, data, event)))
        }))
    }

    /// Settles `event`, which the fork takes. A place entry that names an excluded row names the first selected one of its place.
    pub(super) fn settle(&self, event: &mut StoredEvent) {
        let Kind::Places(data, _) = &self.kind else { return };
        if names_selected(self.filter, data, event) { return; }
        let first = self.places.get(&event.iid).and_then(|entry| entry.first);
        if let (Some(first), StoredOperation::Put(cells)) = (first, &mut event.operation) {
            cells.insert(ROW_CELL.to_owned(), Value::Binary(first.row.clone()));
        }
    }
}

/// Weighs one more version of a place's entry, which names a selected row or not, and says whether the entry is selected.
fn weigh_place<'a>(
    places: &mut BTreeMap<Iid, PlaceEntry<'a>>, event: &StoredEvent, named: bool, first: Option<&'a FirstPut>,
) -> bool {
    let mut entry = selection_step::seen_entry(places.get(&event.iid).cloned(), PlaceEntry::unseen(first));
    entry.seen.see(event.system_from, named);
    let selected = entry.seen.is_selected();
    if let Some(entry) = selection_step::kept_entry(selected, entry) { places.insert(event.iid, entry); }
    selected
}

/// Whether the version `event` of a place's entry names a row of `data` that `filter` selects.
fn names_selected(filter: &ForkFilter, data: &TableRef, event: &StoredEvent) -> bool {
    let StoredOperation::Put(cells) = &event.operation else { return false };
    selection_step::selects_row(binary_cell(cells.get(ROW_CELL)).map(|row| filter.contains(data, row)))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The versions that a fork takes of an entry with `versions`, each with whether it names a selected row, where the first
    /// selected put was at `first`.
    fn taken(first: Option<i64>, versions: &[(i64, bool)]) -> Vec<i64> {
        let mut entry = PlaceVersions::unseen(first.map(Timestamp));
        for (at, named) in versions { entry.see(Timestamp(*at), *named); }
        assert_eq!(entry.is_selected(), versions.iter().any(|(at, named)| entry.takes(Timestamp(*at), *named)));
        versions.iter().filter(|(at, named)| entry.takes(Timestamp(*at), *named)).map(|(at, _)| *at).collect()
    }

    #[test]
    fn a_place_entry_is_found_from_the_first_selected_put_and_tells_of_no_other_row() {
        assert_eq!(taken(Some(1), &[(1, true), (2, false), (3, true), (4, false)]), [1, 3]);
        assert_eq!(taken(Some(1), &[(4, false), (3, true), (2, false)]), [3, 2], "a cleanup dropped the version at 1, in any order");
        assert_eq!(taken(Some(3), &[(1, false), (5, false), (7, false)]), [5], "only an excluded row's versions are left");
        assert!(taken(None, &[(1, false), (2, false)]).is_empty(), "no selected row is at the place");
    }

    #[test]
    fn a_place_is_found_at_every_cut_that_its_retained_versions_cover() {
        // Every history of five versions, each naming a selected row or not, after a cleanup up to each floor.
        for named in 0..32_u32 {
            let versions: Vec<(i64, bool)> = (0..5_u32).map(|at| (i64::from(at), (named >> at) & 1 == 1)).collect();
            let first = versions.iter().find(|(_, named)| *named).map(|(at, _)| *at);
            for floor in 0..versions.len() {
                let kept = taken(first, &versions[floor..]);
                for cut in floor as i64..5 {
                    assert_eq!(kept.iter().any(|at| *at <= cut), first.is_some_and(|first| first <= cut), "{named:b} {floor} {cut}");
                }
            }
        }
    }
}
