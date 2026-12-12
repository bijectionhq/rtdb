//! The interest index of one typed change feed: the interests a client registered, each a selection under the id it
//! chose and the authority it was admitted under, indexed by table and then by place, place family and every-place, so
//! a touched row finds the interests that read it without visiting the others.
//!
//! The index is a passive value. A live feed ([`super::verbs::change_feed`]) amends it one registration or renewal at a
//! time, charges each interest to the feed's memory and holds each interest's own authority; a sealed read builds one
//! for its request alone, every interest under the request's authority.

use rtdb_typed::summary_witness::SummaryWitness;
use rtdb_typed::filter::{ValidSelect, WitnessSelection};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::Arc,
};

use rtdb_typed::interest::{IndexedSelection, PlaceFamilyRows, Selection, WitnessInterest};
use rtdb_typed::changes::{WriterChangeCursor, lanes::Lane};
use rtdb_budget::memory::MemoryReservation;
use rtdb_effects::WallTime;
use rtdb_typed::model::TableName;
use rtdb_value::labels::ReaderScope;
use tonic::Status;

use crate::protocol::proto;
use rtdb_adapter_api::typed as typed_wire;

/// The id a client gives an interest, distinct among its feed's live interests.
pub type InterestId = u64;

/// What one interest reads under: the authority `A` that admitted it, the label scope that authority reads (absent,
/// every label), and when that authority lapses unless it is renewed (absent, never).
pub struct Admission<A> {
    pub authority: A,
    pub scope: ReaderScope,
    pub lapses_at: Option<WallTime>,
}

impl Admission<()> {
    /// The admission of a sealed read's interests: the request's own authority, read under `scope`, checked once for the
    /// whole request.
    pub fn request(scope: ReaderScope) -> Self { Self { authority: (), scope, lapses_at: None } }
}

/// The interests of one feed, each under its own [`Admission`].
pub struct InterestIndex<A = ()> {
    interests: BTreeMap<InterestId, Registered<A>>,
    tables: BTreeMap<TableName, TableInterests>,
    /// Each lapsing interest by the time its authority lapses.
    lapses: BTreeSet<(WallTime, InterestId)>,
}

impl<A> Default for InterestIndex<A> {
    fn default() -> Self { Self { interests: BTreeMap::new(), tables: BTreeMap::new(), lapses: BTreeSet::new() } }
}

/// One live interest, with its admission and the memory it is charged, released when it is unregistered: its
/// registration's charge, and its latest renewal's.
struct Registered<A> {
    target: Target,
    admission: Admission<A>,
    _charge: Option<Arc<MemoryReservation>>,
    _renewal: Option<Arc<MemoryReservation>>,
}

pub enum Target {
    Selection(Selection),
    LatestRows(PlaceFamilyRows),
    Witnessed(WitnessInterest),
    Keyed(KeyedInterest),
}

pub struct KeyedInterest {
    pub rows: typed_wire::changes::keyed::KeyedRows,
    pub lane: Lane<WriterChangeCursor>,
}

impl KeyedInterest {
    pub fn place(&self) -> &[u8] {
        self.rows.selection.places.first().expect("a keyed interest names one place")
    }
}

impl Target {
    fn selection(&self) -> Option<&Selection> {
        match self {
            Self::Selection(selection) => Some(selection),
            Self::LatestRows(rows) => Some(rows.selection()),
            Self::Witnessed(witness) => witness.rows(),
            Self::Keyed(_) => None,
        }
    }
}

/// The interests of one table, by what each reads, and the distinct label scopes they read under, each with the count
/// of its interests.
#[derive(Default)]
struct TableInterests {
    every_place: BTreeSet<InterestId>,
    places: HashMap<Vec<u8>, BTreeSet<InterestId>>,
    families: HashMap<Vec<u8>, BTreeSet<InterestId>>,
    scopes: Vec<(ReaderScope, usize)>,
}

impl TableInterests {
    fn is_empty(&self) -> bool { self.every_place.is_empty() && self.places.is_empty() && self.families.is_empty() }

    fn add_scope(&mut self, scope: &ReaderScope) {
        match self.scopes.iter_mut().find(|(held, _)| held == scope) {
            Some((_, count)) => *count += 1,
            None => self.scopes.push((scope.clone(), 1)),
        }
    }

    fn drop_scope(&mut self, scope: &ReaderScope) {
        if let Some(at) = self.scopes.iter().position(|(held, _)| held == scope) {
            self.scopes[at].1 -= 1;
            if self.scopes[at].1 == 0 { self.scopes.swap_remove(at); }
        }
    }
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

/// The storage keys of `place`'s rows: every key with its length and bytes as prefix ([`rtdb_value::place::row_key`]),
/// or none when no storage key can hold a place that long.
fn place_keys(place: &[u8]) -> Option<(Vec<u8>, Option<Vec<u8>>)> {
    rtdb_value::place::place_key_range(place)
}

/// A registration under an id that is already live.
#[derive(Debug, PartialEq, Eq)]
pub struct DuplicateInterest(pub InterestId);

/// The bounded selections in a sealed read, before the request acquires its scope.
pub(crate) struct SealedInterests {
    rows: Vec<(InterestId, Selection)>,
    indexed: BTreeMap<InterestId, IndexedSelection>,
}

impl SealedInterests {
    pub(crate) fn decode(interests: &[proto::Interest]) -> Result<Self, Status> {
        use super::verbs::fields::{interest, require, require_limit};
        const MAX: usize = 64;
        require_limit(
            !interests.is_empty() && interests.len() <= MAX, proto::refusal::LimitKind::BatchSize, MAX as u64,
            "a paged change read names 1 to 64 interests",
        )?;
        let mut ids = BTreeSet::new();
        let mut rows = Vec::with_capacity(interests.len());
        let mut indexed = BTreeMap::new();
        for entry in interests {
            let selection = interest(entry)?;
            require(ids.insert(entry.id), "interest ids are distinct")?;
            match typed_wire::change_selection(selection)? {
                typed_wire::ChangeSelection::Rows(selection) => rows.push((entry.id, selection)),
                typed_wire::ChangeSelection::Indexed(selection) => { indexed.insert(entry.id, selection); }
            }
        }
        Ok(Self { rows, indexed })
    }

    pub(crate) fn is_indexed(&self) -> bool { !self.indexed.is_empty() }

    pub(crate) fn admit(self, scope: ReaderScope) -> (InterestIndex, BTreeMap<InterestId, IndexedSelection>) {
        let mut index = InterestIndex::default();
        for (id, selection) in self.rows {
            index.register(id, selection, Admission::request(scope.clone()), None)
                .expect("decoded sealed interest ids are distinct");
        }
        (index, self.indexed)
    }
}

impl<A> InterestIndex<A> {
    /// Adds `selection` under `id` and `admission`, holding `charge` while it is live.
    pub fn register(
        &mut self, id: InterestId, selection: Selection, admission: Admission<A>, charge: Option<Arc<MemoryReservation>>,
    ) -> Result<(), DuplicateInterest> {
        self.register_target(id, Target::Selection(selection), admission, charge)
    }

    pub fn register_target(
        &mut self, id: InterestId, target: Target, admission: Admission<A>, charge: Option<Arc<MemoryReservation>>,
    ) -> Result<(), DuplicateInterest> {
        if self.interests.contains_key(&id) {
            return Err(DuplicateInterest(id));
        }
        if let Some(selection) = target.selection() {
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
            table.add_scope(&admission.scope);
        }
        if let Some(at) = admission.lapses_at {
            self.lapses.insert((at, id));
        }
        self.interests.insert(id, Registered { target, admission, _charge: charge, _renewal: None });
        Ok(())
    }

    /// Puts the live interest `id` under `admission`, holding `charge` in place of its former renewal's, and keeps its
    /// selection and its registration's charge; whether it was live. An interest not live is left unregistered.
    pub fn renew(&mut self, id: InterestId, admission: Admission<A>, charge: Option<Arc<MemoryReservation>>) -> bool {
        let Some(registered) = self.interests.get_mut(&id) else { return false };
        if let Some(at) = registered.admission.lapses_at {
            self.lapses.remove(&(at, id));
        }
        if let Some(at) = admission.lapses_at {
            self.lapses.insert((at, id));
        }
        if let Some(table) = registered.target.selection().and_then(|selection| self.tables.get_mut(&selection.table)) {
            table.drop_scope(&registered.admission.scope);
            table.add_scope(&admission.scope);
        }
        registered.admission = admission;
        registered._renewal = charge;
        true
    }

    /// Drops the interest `id`, releasing its charge; whether it was live.
    pub fn unregister(&mut self, id: InterestId) -> bool {
        let Some(Registered { target, admission, .. }) = self.interests.remove(&id) else { return false };
        if let Some(at) = admission.lapses_at {
            self.lapses.remove(&(at, id));
        }
        let Some(selection) = target.selection() else { return true };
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
        table.drop_scope(&admission.scope);
        if table.is_empty() {
            self.tables.remove(&selection.table);
        }
        true
    }

    pub fn is_empty(&self) -> bool { self.interests.is_empty() }

    pub fn len(&self) -> usize { self.interests.len() }

    /// The live interest `id`.
    pub fn get(&self, id: InterestId) -> Option<&Selection> { self.target(id)?.selection() }

    pub fn target(&self, id: InterestId) -> Option<&Target> {
        self.interests.get(&id).map(|registered| &registered.target)
    }

    pub fn latest_rows(&self) -> impl Iterator<Item = &PlaceFamilyRows> {
        self.interests.values().filter_map(|registered| match &registered.target {
            Target::LatestRows(rows) => Some(rows),
            Target::Selection(_) | Target::Witnessed(_) | Target::Keyed(_) => None,
        })
    }

    pub fn keyed(&self) -> impl Iterator<Item = (InterestId, &KeyedInterest, &Admission<A>)> {
        self.interests.iter().filter_map(|(&id, registered)| match &registered.target {
            Target::Keyed(keyed) => Some((id, keyed, &registered.admission)),
            Target::Selection(_) | Target::LatestRows(_) | Target::Witnessed(_) => None,
        })
    }

    pub fn witnesses(&self) -> impl Iterator<Item = (InterestId, &rtdb_index::witness::WitnessEvidence<WitnessSelection, SummaryWitness>, &ReaderScope)> {
        self.interests.iter().filter_map(|(&id, registered)| match &registered.target {
            Target::Selection(_) | Target::LatestRows(_) | Target::Keyed(_) => None,
            Target::Witnessed(witness) => Some((id, &witness.evidence, &registered.admission.scope)),
        })
    }

    pub fn valid(&self, id: InterestId) -> ValidSelect {
        match self.target(id) {
            Some(Target::Witnessed(witness)) => witness.evidence.selection().valid,
            _ => ValidSelect::All,
        }
    }

    /// Each live interest's authority, ascending by id.
    pub fn authorities(&self) -> impl Iterator<Item = (InterestId, &A)> {
        self.interests.iter().map(|(id, registered)| (*id, &registered.admission.authority))
    }

    /// The earliest time a live interest's authority lapses, if any does.
    pub fn next_lapse(&self) -> Option<WallTime> { self.lapses.first().map(|(at, _)| *at) }

    /// The live interests whose authority lapses at or before `at`, ascending by lapse.
    pub fn lapsed(&self, at: WallTime) -> Vec<InterestId> {
        self.lapses.iter().take_while(|(lapses, _)| *lapses <= at).map(|(_, id)| *id).collect()
    }

    /// Whether any interest follows every place of its table.
    pub fn any_every_place(&self) -> bool { self.tables.values().any(|table| !table.every_place.is_empty()) }

    /// The tables some interest reads, ascending.
    pub fn tables(&self) -> impl Iterator<Item = &TableName> { self.tables.keys() }

    /// The distinct label scopes the interests of `table` read under.
    pub fn scopes(&self, table: &TableName) -> impl Iterator<Item = &ReaderScope> {
        self.tables.get(table).into_iter().flat_map(|interests| interests.scopes.iter().map(|(scope, _)| scope))
    }

    pub fn range_completeness(&self, through: u64, partial: bool) -> impl Iterator<Item = proto::ChangeRangeCompleteness> + '_ {
        self.interests.iter().filter_map(|(&interest, registered)| Some((interest, registered.target.selection()?)))
            .flat_map(move |(interest, selection)| {
                rtdb_typed::changes::range_completeness(selection, rtdb_value::coord::Version(through), partial)
                    .map(move |bound| proto::ChangeRangeCompleteness {
                        interest,
                        range: Some(proto::ByteRange { start: bound.start.into(), end: bound.end.map(Into::into) }),
                        complete_through: bound.complete_through.0,
                    })
            })
    }

    /// An address alone proves only table membership.
    pub fn reading_markers<'a>(&'a self, table: &TableName)
        -> impl Iterator<Item = (InterestId, &'a ReaderScope)> + 'a
    {
        self.tables.get(table).into_iter().flat_map(|interests| interests.every_place.iter().copied())
            .filter_map(|id| {
                let registered = self.interests.get(&id)?;
                let selection = registered.target.selection()?;
                selection.filter.is_none().then_some((id, &registered.admission.scope))
            })
    }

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

    /// The interests of `table` that read `place`, ascending by id, each once, with the label scope each reads under.
    pub fn reading<'a>(
        &'a self, table: &TableName, place: &[u8],
    ) -> impl Iterator<Item = (InterestId, &'a Selection, &'a ReaderScope)> + 'a {
        let ids = self.tables.get(table).map(|interests| {
            let mut ids = interests.every_place.clone();
            if let Some(placed) = interests.places.get(place) { ids.extend(placed); }
            if let Some(family) = interests.families.get(rtdb_value::place::family_of(place)) { ids.extend(family); }
            ids
        }).unwrap_or_default();
        ids.into_iter().filter_map(move |id| {
            let registered = self.interests.get(&id)?;
            Some((id, registered.target.selection()?, &registered.admission.scope))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table(name: &str) -> TableName {
        typed_wire::selection(&proto::Selection {
            table: Some(proto::Table { schema: "app".into(), name: name.into() }), ..Default::default()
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
        index.reading(&table(name), place).map(|(id, ..)| id).collect()
    }

    #[test]
    fn a_touched_place_finds_only_the_interests_that_read_it() {
        let mut index = InterestIndex::default();
        index.register(1, selection("items", &[b"home"], &[]), Admission::request(ReaderScope::Unrestricted), None).unwrap();
        index.register(2, selection("items", &[b"away"], &[]), Admission::request(ReaderScope::Unrestricted), None).unwrap();
        index.register(3, selection("items", &[], &[b"tenant"]), Admission::request(ReaderScope::Unrestricted), None).unwrap();
        index.register(4, selection("items", &[], &[]), Admission::request(ReaderScope::Unrestricted), None).unwrap();
        index.register(5, selection("other", &[b"home"], &[]), Admission::request(ReaderScope::Unrestricted), None).unwrap();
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
        index.register(7, selection("items", &[b"tenant\0member"], &[b"tenant"]), Admission::request(ReaderScope::Unrestricted), None).unwrap();
        assert_eq!(reading(&index, "items", b"tenant\0member"), [7]);
    }

    #[test]
    fn a_live_id_is_registered_once_and_an_unregistered_interest_matches_nothing() {
        let mut index = InterestIndex::default();
        index.register(1, selection("items", &[b"home"], &[]), Admission::request(ReaderScope::Unrestricted), None).unwrap();
        assert_eq!(index.register(1, selection("items", &[b"away"], &[]), Admission::request(ReaderScope::Unrestricted), None), Err(DuplicateInterest(1)));
        assert_eq!(reading(&index, "items", b"away"), Vec::<InterestId>::new(), "the refused registration left no trace");
        assert!(index.unregister(1));
        assert!(!index.unregister(1));
        assert!(index.is_empty());
        assert_eq!(index.tables().count(), 0, "a table no interest reads leaves the index");
        index.register(1, selection("items", &[b"away"], &[]), Admission::request(ReaderScope::Unrestricted), None).unwrap();
        assert_eq!(reading(&index, "items", b"away"), [1], "an unregistered id may be registered again");
    }

    #[test]
    fn more_than_sixty_four_interests_are_indexed() {
        let mut index = InterestIndex::default();
        for id in 0..1000u64 {
            let place = id.to_be_bytes();
            index.register(id, selection("items", &[&place], &[]), Admission::request(ReaderScope::Unrestricted), None).unwrap();
        }
        assert_eq!(index.len(), 1000);
        assert_eq!(reading(&index, "items", &999u64.to_be_bytes()), [999]);
    }

    #[test]
    fn an_interest_charge_is_released_when_it_is_unregistered() {
        let budget = rtdb_budget::memory::MemoryBudget::new(1024);
        let mut index = InterestIndex::default();
        index.register(1, selection("items", &[b"home"], &[]), Admission::request(ReaderScope::Unrestricted), Some(budget.reserve(512).unwrap())).unwrap();
        assert_eq!(budget.used_bytes(), 512);
        index.unregister(1);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn a_table_of_placed_interests_is_read_only_at_their_places() {
        let mut index = InterestIndex::default();
        index.register(1, selection("items", &[b"home"], &[]), Admission::request(ReaderScope::Unrestricted), None).unwrap();
        index.register(2, selection("items", &[b"away", b"home"], &[]), Admission::request(ReaderScope::Unrestricted), None).unwrap();
        let range = |place: &[u8]| {
            let start = rtdb_value::place::row_key(place, &[]);
            let mut end = start.clone();
            *end.last_mut().unwrap() += 1;
            (start, Some(end))
        };
        assert_eq!(index.table_read(&table("items")), TableRead::Places(vec![range(b"away"), range(b"home")]));
        let TableRead::Places(ranges) = index.table_read(&table("items")) else { unreachable!() };
        let (start, end) = &ranges[1];
        let held = |key: &[u8]| key >= start.as_slice() && end.as_ref().is_none_or(|end| key < end.as_slice());
        assert!(held(&rtdb_value::place::row_key(b"home", b"id")));
        assert!(!held(&rtdb_value::place::row_key(b"homes", b"id")), "a longer place sharing the bytes is another prefix");
        assert!(!held(&rtdb_value::place::row_key(b"hom", b"eid")));
    }

    #[test]
    fn an_every_place_or_family_interest_widens_its_table_to_the_whole_table() {
        let mut index = InterestIndex::default();
        index.register(1, selection("items", &[b"home"], &[]), Admission::request(ReaderScope::Unrestricted), None).unwrap();
        index.register(2, selection("items", &[], &[]), Admission::request(ReaderScope::Unrestricted), None).unwrap();
        index.register(3, selection("other", &[b"home"], &[]), Admission::request(ReaderScope::Unrestricted), None).unwrap();
        index.register(4, selection("other", &[], &[b"tenant"]), Admission::request(ReaderScope::Unrestricted), None).unwrap();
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

    fn scoped(read: &[u8]) -> ReaderScope {
        ReaderScope::scoped(rtdb_value::labels::LabelScope { read: [read.to_vec()].into(), write: Default::default() })
    }

    fn admitted(authority: &'static str, scope: ReaderScope, lapses_at: Option<i64>) -> Admission<&'static str> {
        Admission { authority, scope, lapses_at: lapses_at.map(WallTime::from_micros) }
    }

    #[test]
    fn each_interest_reads_under_its_own_scope_and_a_table_lists_each_scope_once() {
        let mut index = InterestIndex::default();
        index.register(1, selection("items", &[b"home"], &[]), admitted("reader", scoped(b"red"), None), None).unwrap();
        index.register(2, selection("items", &[], &[]), admitted("writer", ReaderScope::Unrestricted, None), None).unwrap();
        index.register(3, selection("items", &[b"home"], &[]), admitted("other", scoped(b"red"), None), None).unwrap();
        assert_eq!(index.scopes(&table("items")).collect::<Vec<_>>(), [&scoped(b"red"), &ReaderScope::Unrestricted]);
        let read = index.reading(&table("items"), b"home").map(|(id, _, scope)| (id, scope.clone())).collect::<Vec<_>>();
        assert_eq!(read, [(1, scoped(b"red")), (2, ReaderScope::Unrestricted), (3, scoped(b"red"))]);
        assert_eq!(index.authorities().collect::<Vec<_>>(), [(1, &"reader"), (2, &"writer"), (3, &"other")]);
        index.unregister(2);
        assert_eq!(index.scopes(&table("items")).collect::<Vec<_>>(), [&scoped(b"red")]);
    }

    #[test]
    fn a_renewal_replaces_the_authority_scope_and_lapse_and_keeps_the_selection() {
        let mut index = InterestIndex::default();
        index.register(1, selection("items", &[b"home"], &[]), admitted("first", ReaderScope::PublicOnly, Some(100)), None).unwrap();
        index.register(2, selection("items", &[b"away"], &[]), admitted("second", ReaderScope::PublicOnly, Some(200)), None).unwrap();
        assert_eq!(index.next_lapse(), Some(WallTime::from_micros(100)));
        assert_eq!(index.lapsed(WallTime::from_micros(150)), [1]);
        assert!(index.renew(1, admitted("renewed", scoped(b"red"), Some(400)), None));
        assert_eq!(index.next_lapse(), Some(WallTime::from_micros(200)), "the former lapse is gone");
        assert_eq!(index.lapsed(WallTime::from_micros(400)), [2, 1]);
        assert_eq!(index.get(1), Some(&selection("items", &[b"home"], &[])));
        assert_eq!(index.authorities().next(), Some((1, &"renewed")));
        assert_eq!(index.scopes(&table("items")).collect::<Vec<_>>(), [&ReaderScope::PublicOnly, &scoped(b"red")]);
        assert!(!index.renew(9, admitted("absent", ReaderScope::PublicOnly, None), None), "an id not live is not renewed");
        assert!(index.get(9).is_none());
        index.unregister(2);
        index.unregister(1);
        assert_eq!(index.next_lapse(), None, "an unregistered interest lapses no more");
    }

    #[test]
    fn a_renewal_charge_replaces_the_former_renewal_charge_beside_the_registration_charge() {
        let budget = rtdb_budget::memory::MemoryBudget::new(1024);
        let mut index = InterestIndex::default();
        index.register(1, selection("items", &[b"home"], &[]), Admission::request(ReaderScope::Unrestricted), Some(budget.reserve(512).unwrap())).unwrap();
        assert!(index.renew(1, Admission::request(ReaderScope::Unrestricted), Some(budget.reserve(256).unwrap())));
        assert_eq!(budget.used_bytes(), 768);
        assert!(index.renew(1, Admission::request(ReaderScope::Unrestricted), Some(budget.reserve(128).unwrap())));
        assert_eq!(budget.used_bytes(), 640, "renewing again holds only the latest renewal's charge");
        index.unregister(1);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn a_request_reusing_an_interest_id_is_refused() {
        let interest = |id| proto::Interest {
            id,
            target: Some(proto::interest::Target::Selection(proto::Selection { table: Some(proto::Table { schema: "app".into(), name: "items".into() }), ..Default::default() })),
        };
        assert_eq!(SealedInterests::decode(&[interest(1), interest(2)]).unwrap().admit(ReaderScope::Unrestricted).0.len(), 2);
        assert!(SealedInterests::decode(&[interest(1), interest(1)]).is_err());
        assert!(SealedInterests::decode(&[proto::Interest { id: 3, target: None }]).is_err());
    }
}
