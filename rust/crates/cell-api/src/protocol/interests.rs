//! The interest index of one typed change feed: the interests a client registered, each a selection under the id it
//! chose, indexed by table and then by place, place family and every-place, so a touched row finds the interests that
//! read it without visiting the others.
//!
//! The index is a passive value. A live feed ([`super::verbs::change_feed`]) amends it one registration at a time and
//! charges each interest to the feed's memory; a sealed read builds one for its request alone.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::Arc,
};

use rtdb_budget::memory::MemoryReservation;
use rtdb_tx::typed::model::TableName;
use tonic::Status;

use crate::protocol::{proto, typed_wire::{self, Selection}};

/// The id a client gives an interest, distinct among its feed's live interests.
pub type InterestId = u64;

/// The interests of one feed.
#[derive(Default)]
pub struct InterestIndex {
    interests: BTreeMap<InterestId, Registered>,
    tables: BTreeMap<TableName, TableInterests>,
}

/// One live interest, with the memory it is charged, released when it is unregistered.
struct Registered {
    selection: Selection,
    _charge: Option<Arc<MemoryReservation>>,
}

/// The interests of one table, by what each reads.
#[derive(Default)]
struct TableInterests {
    every_place: BTreeSet<InterestId>,
    places: HashMap<Vec<u8>, BTreeSet<InterestId>>,
    families: HashMap<Vec<u8>, BTreeSet<InterestId>>,
}

impl TableInterests {
    fn is_empty(&self) -> bool { self.every_place.is_empty() && self.places.is_empty() && self.families.is_empty() }
}

/// What one page reads of a table for the interests on it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TableRead {
    /// Every touched row of the table: some interest follows every place of it, or a place family, whose places are
    /// keyed under as many length prefixes as places can have, so no key range holds the family alone.
    Whole,
    /// Only the storage keys of the interests' explicit places, one range per place (its length and bytes as the key
    /// prefix), ascending and disjoint.
    Places(Vec<(Vec<u8>, Option<Vec<u8>>)>),
}

/// The storage keys of `place`'s rows: every key with its length and bytes as prefix ([`rtdb_format::place::row_key`]),
/// or none when no storage key can hold a place that long.
fn place_keys(place: &[u8]) -> Option<(Vec<u8>, Option<Vec<u8>>)> {
    u16::try_from(place.len()).ok()?;
    let start = rtdb_format::place::row_key(place, &[]);
    let mut end = start.clone();
    while end.last() == Some(&u8::MAX) { end.pop(); }
    let end = match end.last_mut() {
        Some(last) => {
            *last += 1;
            Some(end)
        }
        None => None,
    };
    Some((start, end))
}

/// A registration under an id that is already live.
#[derive(Debug, PartialEq, Eq)]
pub struct DuplicateInterest(pub InterestId);

impl InterestIndex {
    /// The index of a request's interests, refusing an interest that does not decode or reuses an id.
    pub fn of(interests: &[proto::Interest]) -> Result<Self, Status> {
        let mut index = Self::default();
        for interest in interests {
            let selection = interest.selection.as_ref()
                .ok_or_else(|| crate::protocol::status::invalid_request_status("an interest names its selection"))?;
            index.register(interest.id, typed_wire::selection(selection)?, None)
                .map_err(|_| crate::protocol::status::invalid_request_status("interest ids are distinct"))?;
        }
        Ok(index)
    }

    /// Adds `selection` under `id`, holding `charge` while it is live.
    pub fn register(
        &mut self, id: InterestId, selection: Selection, charge: Option<Arc<MemoryReservation>>,
    ) -> Result<(), DuplicateInterest> {
        if self.interests.contains_key(&id) {
            return Err(DuplicateInterest(id));
        }
        let table = self.tables.entry(selection.table.clone()).or_default();
        if selection.every_place() {
            table.every_place.insert(id);
        }
        for place in &selection.places {
            table.places.entry(place.clone()).or_default().insert(id);
        }
        for family in &selection.families {
            table.families.entry(family.clone()).or_default().insert(id);
        }
        self.interests.insert(id, Registered { selection, _charge: charge });
        Ok(())
    }

    /// Drops the interest `id`, releasing its charge; whether it was live.
    pub fn unregister(&mut self, id: InterestId) -> bool {
        let Some(Registered { selection, .. }) = self.interests.remove(&id) else { return false };
        let Some(table) = self.tables.get_mut(&selection.table) else { return true };
        table.every_place.remove(&id);
        let drop_from = |entries: &mut HashMap<Vec<u8>, BTreeSet<InterestId>>, keys: &BTreeSet<Vec<u8>>| {
            for key in keys {
                if let Some(ids) = entries.get_mut(key) {
                    ids.remove(&id);
                    if ids.is_empty() { entries.remove(key); }
                }
            }
        };
        drop_from(&mut table.places, &selection.places);
        drop_from(&mut table.families, &selection.families);
        if table.is_empty() {
            self.tables.remove(&selection.table);
        }
        true
    }

    pub fn is_empty(&self) -> bool { self.interests.is_empty() }

    pub fn len(&self) -> usize { self.interests.len() }

    /// The live interest `id`.
    pub fn get(&self, id: InterestId) -> Option<&Selection> { self.interests.get(&id).map(|registered| &registered.selection) }

    /// Whether any interest follows every place of its table.
    pub fn any_every_place(&self) -> bool { self.tables.values().any(|table| !table.every_place.is_empty()) }

    /// The tables some interest reads, ascending.
    pub fn tables(&self) -> impl Iterator<Item = &TableName> { self.tables.keys() }

    /// What a page reads of `table` for its interests: only the key ranges of their explicit places, unless one follows
    /// every place or a family. A table no interest reads is read whole by no page ([`Self::tables`] omits it).
    pub fn table_read(&self, table: &TableName) -> TableRead {
        let Some(interests) = self.tables.get(table) else { return TableRead::Whole };
        if !interests.every_place.is_empty() || !interests.families.is_empty() {
            return TableRead::Whole;
        }
        let mut ranges = interests.places.keys().map(Vec::as_slice).filter_map(place_keys).collect::<Vec<_>>();
        ranges.sort();
        TableRead::Places(ranges)
    }

    /// The interests of `table` that read `place`, ascending by id, each once.
    pub fn reading<'a>(&'a self, table: &TableName, place: &[u8]) -> impl Iterator<Item = (InterestId, &'a Selection)> + 'a {
        let ids = self.tables.get(table).map(|interests| {
            let mut ids = interests.every_place.clone();
            if let Some(placed) = interests.places.get(place) { ids.extend(placed); }
            if let Some(family) = interests.families.get(rtdb_format::place::family_of(place)) { ids.extend(family); }
            ids
        }).unwrap_or_default();
        ids.into_iter().filter_map(move |id| self.interests.get(&id).map(|registered| (id, &registered.selection)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table(name: &str) -> TableName {
        typed_wire::selection(&proto::Selection {
            table: Some(proto::Table { schema: "public".into(), name: name.into() }), ..Default::default()
        }).unwrap().table
    }

    fn selection(name: &str, places: &[&[u8]], families: &[&[u8]]) -> Selection {
        Selection {
            table: table(name),
            places: places.iter().map(|place| place.to_vec()).collect(),
            families: families.iter().map(|family| family.to_vec()).collect(),
            filter: None,
            ids_only: false,
        }
    }

    fn reading(index: &InterestIndex, name: &str, place: &[u8]) -> Vec<InterestId> {
        index.reading(&table(name), place).map(|(id, _)| id).collect()
    }

    #[test]
    fn a_touched_place_finds_only_the_interests_that_read_it() {
        let mut index = InterestIndex::default();
        index.register(1, selection("items", &[b"home"], &[]), None).unwrap();
        index.register(2, selection("items", &[b"away"], &[]), None).unwrap();
        index.register(3, selection("items", &[], &[b"tenant"]), None).unwrap();
        index.register(4, selection("items", &[], &[]), None).unwrap();
        index.register(5, selection("other", &[b"home"], &[]), None).unwrap();
        assert_eq!(reading(&index, "items", b"home"), [1, 4]);
        assert_eq!(reading(&index, "items", b"tenant\0member"), [3, 4]);
        assert_eq!(reading(&index, "items", b"elsewhere"), [4]);
        assert_eq!(reading(&index, "other", b"home"), [5]);
        assert!(reading(&index, "absent", b"home").is_empty());
        assert!(index.any_every_place());
    }

    #[test]
    fn an_interest_reading_a_place_twice_is_found_once() {
        let mut index = InterestIndex::default();
        index.register(7, selection("items", &[b"tenant\0member"], &[b"tenant"]), None).unwrap();
        assert_eq!(reading(&index, "items", b"tenant\0member"), [7]);
    }

    #[test]
    fn a_live_id_is_registered_once_and_an_unregistered_interest_matches_nothing() {
        let mut index = InterestIndex::default();
        index.register(1, selection("items", &[b"home"], &[]), None).unwrap();
        assert_eq!(index.register(1, selection("items", &[b"away"], &[]), None), Err(DuplicateInterest(1)));
        assert_eq!(reading(&index, "items", b"away"), Vec::<InterestId>::new(), "the refused registration left no trace");
        assert!(index.unregister(1));
        assert!(!index.unregister(1));
        assert!(index.is_empty());
        assert_eq!(index.tables().count(), 0, "a table no interest reads leaves the index");
        index.register(1, selection("items", &[b"away"], &[]), None).unwrap();
        assert_eq!(reading(&index, "items", b"away"), [1], "an unregistered id may be registered again");
    }

    #[test]
    fn more_than_sixty_four_interests_are_indexed() {
        let mut index = InterestIndex::default();
        for id in 0..1000u64 {
            let place = id.to_be_bytes();
            index.register(id, selection("items", &[&place], &[]), None).unwrap();
        }
        assert_eq!(index.len(), 1000);
        assert_eq!(reading(&index, "items", &999u64.to_be_bytes()), [999]);
    }

    #[test]
    fn an_interest_charge_is_released_when_it_is_unregistered() {
        let budget = rtdb_budget::memory::MemoryBudget::new(1024);
        let mut index = InterestIndex::default();
        index.register(1, selection("items", &[b"home"], &[]), Some(budget.reserve(512).unwrap())).unwrap();
        assert_eq!(budget.used_bytes(), 512);
        index.unregister(1);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn a_table_of_placed_interests_is_read_only_at_their_places() {
        let mut index = InterestIndex::default();
        index.register(1, selection("items", &[b"home"], &[]), None).unwrap();
        index.register(2, selection("items", &[b"away", b"home"], &[]), None).unwrap();
        let range = |place: &[u8]| {
            let start = rtdb_format::place::row_key(place, &[]);
            let mut end = start.clone();
            *end.last_mut().unwrap() += 1;
            (start, Some(end))
        };
        assert_eq!(index.table_read(&table("items")), TableRead::Places(vec![range(b"away"), range(b"home")]));
        let TableRead::Places(ranges) = index.table_read(&table("items")) else { unreachable!() };
        let (start, end) = &ranges[1];
        let held = |key: &[u8]| key >= start.as_slice() && end.as_ref().is_none_or(|end| key < end.as_slice());
        assert!(held(&rtdb_format::place::row_key(b"home", b"id")));
        assert!(!held(&rtdb_format::place::row_key(b"homes", b"id")), "a longer place sharing the bytes is another prefix");
        assert!(!held(&rtdb_format::place::row_key(b"hom", b"eid")));
    }

    #[test]
    fn an_every_place_or_family_interest_widens_its_table_to_the_whole_table() {
        let mut index = InterestIndex::default();
        index.register(1, selection("items", &[b"home"], &[]), None).unwrap();
        index.register(2, selection("items", &[], &[]), None).unwrap();
        index.register(3, selection("other", &[b"home"], &[]), None).unwrap();
        index.register(4, selection("other", &[], &[b"tenant"]), None).unwrap();
        assert_eq!(index.table_read(&table("items")), TableRead::Whole);
        assert_eq!(index.table_read(&table("other")), TableRead::Whole);
        index.unregister(2);
        assert!(matches!(index.table_read(&table("items")), TableRead::Places(ranges) if ranges.len() == 1));
    }

    #[test]
    fn a_place_of_maximal_bytes_is_read_to_the_end_of_the_table() {
        assert_eq!(place_keys(&[u8::MAX; 2]).unwrap().1, Some(vec![0, 3]));
        let place = vec![u8::MAX; usize::from(u16::MAX)];
        assert_eq!(place_keys(&place).unwrap().1, None);
        assert_eq!(place_keys(&vec![0; usize::from(u16::MAX) + 1]), None);
    }

    #[test]
    fn a_request_reusing_an_interest_id_is_refused() {
        let interest = |id| proto::Interest {
            id,
            selection: Some(proto::Selection { table: Some(proto::Table { schema: "public".into(), name: "items".into() }), ..Default::default() }),
        };
        assert_eq!(InterestIndex::of(&[interest(1), interest(2)]).unwrap().len(), 2);
        assert!(InterestIndex::of(&[interest(1), interest(1)]).is_err());
        assert!(InterestIndex::of(&[proto::Interest { id: 3, selection: None }]).is_err());
    }
}
