//! Canonical fork inheritance selection shared by hosted and embedded databases.

#![allow(unexpected_cfgs)]

#[path = "fork_filter_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fork_filter_step;

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use rtdb_value::lex::{before, order, shared, smaller, transitive};
#[cfg(verus_keep_ghost)]
use rtdb_value::lawful_keys::one_table;
use rtdb_value::lex_native::compare;
use rtdb_value::place::{Selector, split_key};
use rtdb_value::{error::{Anomaly, Result}, id::TableRef};
use serde::{Deserialize, Serialize};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Maximum number of (table, selector, optional id range) entries accepted when admitting a filtered fork.
pub const MAX_FORK_FILTER_ENTRIES: usize = 64;

pub fn admit_fork_filter(filter: &ForkScopeFilter) -> Result<()> {
    if filter.entries().len() > MAX_FORK_FILTER_ENTRIES {
        return Err(Anomaly::from_code(crate::errors::FORK_RANGE, format!("A fork filter admits at most {MAX_FORK_FILTER_ENTRIES} entries")));
    }
    Ok(())
}

/// One half-open range `[start, end)` of row ids in unsigned lexicographic order (`end: None` is unbounded above).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct ForkIdRange {
    pub start: Vec<u8>,
    pub end: Option<Vec<u8>>,
}

#[cfg(verus_keep_ghost)]
verus! {

impl ForkIdRange {
    /// Whether the row id `id` lies in the range.
    pub open spec fn holds(self, id: Seq<u8>) -> bool {
        !before(id, self.start@) && (self.end matches Some(end) ==> before(id, end@))
    }
}

proof fn nothing_is_before_the_empty_id(id: Seq<u8>)
    ensures !before(id, Seq::<u8>::empty()),
{
    let none = Seq::<u8>::empty();
    if before(id, none) {
        let i = choose|i: int| #[trigger] shared(id, none, i) && smaller(id, none, i);
        assert(i == 0);
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ForkIdRange {
    /// The range `[start, end)`, refused where it holds no id.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
        Ok(range) => range.start == start && range.end == end && range.holds(start@),
        Err(refusal) => refusal.raised_by(crate::errors::FORK_RANGE) && !(Self { start, end }).holds(start@),
    }))]
    pub fn new(start: Vec<u8>, end: Option<Vec<u8>>) -> Result<Self> {
        let range = Self { start, end };
        range.check()?;
        Ok(range)
    }

    /// Refuses a range that holds no id.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> exists|id: Seq<u8>| #[trigger] self.holds(id),
        out is Ok <==> self.holds(self.start@),
        out matches Err(refusal) ==> refusal.raised_by(crate::errors::FORK_RANGE),
    ))]
    pub fn check(&self) -> Result<()> {
        let holds_its_start = fork_filter_step::below_end(match &self.end {
            Some(end) => Some(matches!(compare(self.start.as_slice(), end.as_slice()), Ordering::Less)),
            None => None,
        });
        #[cfg(verus_keep_ghost)]
        proof! {
            order(self.start@, self.start@);
            assert(holds_its_start == self.holds(self.start@));
            if exists|id: Seq<u8>| #[trigger] self.holds(id) {
                let id = choose|id: Seq<u8>| #[trigger] self.holds(id);
                order(id, self.start@);
                if id != self.start@ && self.end is Some { transitive(self.start@, id, self.end->Some_0@); }
            }
        }
        if !holds_its_start {
            return Err(Anomaly::from_code(crate::errors::FORK_RANGE, "A fork id range's end must lie above its start"));
        }
        Ok(())
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.holds(id@)))]
    pub fn contains(&self, id: &[u8]) -> bool {
        let from_start = fork_filter_step::at_or_above_start(matches!(compare(id, self.start.as_slice()), Ordering::Less));
        fork_filter_step::in_range(from_start, from_start && match &self.end {
            Some(end) => matches!(compare(id, end.as_slice()), Ordering::Less),
            None => true,
        })
    }

    /// Whether every id lies in the range.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (forall|id: Seq<u8>| #[trigger] self.holds(id))))]
    fn holds_every_id(&self) -> bool {
        let every = self.start.is_empty() && self.end.is_none();
        #[cfg(verus_keep_ghost)]
        proof! {
            let none = Seq::<u8>::empty();
            if every {
                assert(self.start@ =~= none);
                assert forall|id: Seq<u8>| #[trigger] self.holds(id) by { nothing_is_before_the_empty_id(id); }
            } else if self.start@.len() > 0 {
                assert(shared(none, self.start@, 0) && smaller(none, self.start@, 0));
                assert(!self.holds(none));
            } else {
                let end = self.end->Some_0@;
                order(end, end);
                assert(!self.holds(end));
            }
        }
        every
    }

    /// Whether this range ends strictly below `next`'s start, leaving a gap: neither overlapping nor adjacent.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out ==> forall|id: Seq<u8>| #[trigger] self.holds(id) ==> !next.holds(id),
        out ==> self.end is Some && !self.holds(self.end->Some_0@) && !next.holds(self.end->Some_0@),
        !out && self.end is Some ==> !before(self.end->Some_0@, next.start@),
        self.end is None ==> !out,
    ))]
    fn precedes(&self, next: &Self) -> bool {
        match &self.end {
            Some(end) => {
                let below = matches!(compare(end.as_slice(), next.start.as_slice()), Ordering::Less);
                #[cfg(verus_keep_ghost)]
                proof! {
                    if below {
                        order(end@, end@);
                        assert forall|id: Seq<u8>| #[trigger] self.holds(id) implies !next.holds(id) by {
                            transitive(id, end@, next.start@);
                        }
                    }
                }
                below
            }
            None => false,
        }
    }
}

/// The rows of one table at the places a selector admits, with ids in an optional range (`None` is every id).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Clone), external_derive(Serialize), external_derive(Deserialize)))]
pub struct ForkFilterEntry {
    pub table: TableRef,
    pub selector: Selector,
    pub ids: Option<ForkIdRange>,
}

#[cfg(verus_keep_ghost)]
verus! {

impl ForkFilterEntry {
    /// What the standard library keeps of every set that it makes.
    pub open spec fn kept(self) -> bool { self.selector.kept() }

    /// It names a table, places that a row can have, and a range that holds an id.
    pub open spec fn lawful(self) -> bool {
        &&& self.table.schema@.len() > 0 && self.table.table@.len() > 0
        &&& self.selector.lawful()
        &&& self.ids matches Some(ids) ==> ids.holds(ids.start@)
    }

    /// The row of `table` at `place` with the id `id` is selected.
    pub open spec fn selects(self, table: TableRef, place: Seq<u8>, id: Seq<u8>) -> bool {
        &&& one_table(self.table, table)
        &&& self.selector.admitted(place)
        &&& self.ids matches Some(ids) ==> ids.holds(id)
    }

    /// No row is selected by both.
    pub open spec fn apart_from(self, other: Self) -> bool {
        forall|table: TableRef, place: Seq<u8>, id: Seq<u8>|
            !(#[trigger] self.selects(table, place, id) && #[trigger] other.selects(table, place, id))
    }
}

/// No row is selected by two of the entries.
pub open spec fn all_apart(entries: Seq<ForkFilterEntry>) -> bool {
    forall|i: int, j: int| 0 <= i < j < entries.len() ==> (#[trigger] entries[i]).apart_from(#[trigger] entries[j])
}

pub open spec fn all_kept(entries: Seq<ForkFilterEntry>) -> bool {
    forall|i: int| 0 <= i < entries.len() ==> (#[trigger] entries[i]).kept()
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ForkFilterEntry {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(entry) ==> entry.table == table && entry.selector == selector && entry.ids == ids,
        out matches Ok(entry) ==> entry.kept() ==> entry.lawful(),
        out matches Err(refusal) ==> refusal.raised_by(crate::errors::FORK_RANGE),
    ))]
    pub fn new(table: TableRef, selector: Selector, ids: Option<ForkIdRange>) -> Result<Self> {
        let entry = Self { table, selector, ids };
        entry.check()?;
        Ok(entry)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        self.kept() ==> (out is Ok <==> self.lawful()),
        out matches Err(refusal) ==> refusal.raised_by(crate::errors::FORK_RANGE),
    ))]
    pub fn check(&self) -> Result<()> {
        if self.table.schema.is_empty() || self.table.table.is_empty() {
            return Err(Anomaly::from_code(crate::errors::FORK_RANGE, "A fork filter entry must name a table"));
        }
        if let Err(message) = self.selector.check() {
            return Err(Anomaly::from_code(crate::errors::FORK_RANGE, message));
        }
        match &self.ids {
            Some(ids) => ids.check(),
            None => Ok(()),
        }
    }

    /// Whether every row of a place this entry selects is selected.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self.ids matches Some(ids) ==> forall|id: Seq<u8>| #[trigger] ids.holds(id)),
    ))]
    fn selects_whole_places(&self) -> bool {
        match &self.ids {
            Some(ids) => ids.holds_every_id(),
            None => true,
        }
    }

    /// Whether this entry and a later one of its table select disjoint rows. With one selector their id ranges leave a gap,
    /// and with two selectors they share no place.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures self.kept() && next.kept() && out ==> self.apart_from(*next)))]
    fn leaves_room_for(&self, next: &Self) -> bool {
        if next.selector == self.selector {
            match (&self.ids, &next.ids) {
                (Some(ids), Some(later)) => ids.precedes(later),
                _ => false,
            }
        } else {
            !self.selector.overlaps(&next.selector)
        }
    }
}

impl ForkFilterEntry {
    fn selects_place(&self, table: &TableRef, place: &[u8]) -> bool {
        let same = self.table == *table;
        fork_filter_step::selects_place(same, same && self.selector.admits(place))
    }

    /// Whether the row of `table` at place `place` with id `id` is selected.
    pub fn admits(&self, table: &TableRef, place: &[u8], id: &[u8]) -> bool {
        let selected = self.selects_place(table, place);
        let test = if selected { self.ids.as_ref().map(|ids| ids.contains(id)) } else { None };
        fork_filter_step::selects_row(selected, test)
    }
}

/// Whether no two entries of one table select a common row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures all_kept(entries@) && out ==> all_apart(entries@)))]
fn are_disjoint(entries: &[ForkFilterEntry]) -> bool {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= entries@.len(),
            all_kept(entries@) ==> forall|i: int, j: int| 0 <= i < at && i < j < entries@.len() ==>
                (#[trigger] entries@[i]).apart_from(#[trigger] entries@[j]),
        decreases entries@.len() - at,
    ))]
    while at < entries.len() {
        let entry = &entries[at];
        let mut later = at + 1;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                at < later <= entries@.len(),
                *entry == entries@[at as int],
                all_kept(entries@) ==> forall|j: int| at < j < later ==> entry.apart_from(#[trigger] entries@[j]),
            decreases entries@.len() - later,
        ))]
        while later < entries.len() {
            let other = &entries[later];
            let same_table = other.table == entry.table;
            let separated = same_table && entry.leaves_room_for(other);
            if fork_filter_step::conflicts(same_table, separated) {
                return false;
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                if all_kept(entries@) {
                    assert(entries@[at as int].kept() && entries@[later as int].kept());
                    assert(entry.apart_from(*other));
                }
            }
            later += 1;
        }
        at += 1;
    }
    true
}

/// Rows selected from the parent when preparing a filtered fork: a non-empty set of entries in canonical sorted order,
/// each naming a table, a place selector and an optional id range. Entries of one table with the same selector carry
/// sorted id ranges that neither overlap nor touch; entries of one table with different selectors admit no common place.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawForkFilter")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Clone), external_derive(Serialize), external_derive(Deserialize)))]
pub struct ForkScopeFilter {
    entries: Vec<ForkFilterEntry>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawForkFilter {
    entries: Vec<ForkFilterEntry>,
}

impl TryFrom<RawForkFilter> for ForkScopeFilter {
    type Error = Anomaly;

    fn try_from(raw: RawForkFilter) -> Result<Self> {
        let filter = Self { entries: raw.entries };
        filter.check()?;
        Ok(filter)
    }
}

#[cfg(verus_keep_ghost)]
verus! {

impl ForkScopeFilter {
    pub closed spec fn listed(self) -> Seq<ForkFilterEntry> { self.entries@ }

    /// It has an entry, each entry is lawful, and no row is selected twice.
    pub open spec fn lawful(self) -> bool {
        &&& self.listed().len() > 0
        &&& forall|i: int| 0 <= i < self.listed().len() ==> (#[trigger] self.listed()[i]).lawful()
        &&& all_apart(self.listed())
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ForkScopeFilter {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.listed()))]
    pub(crate) fn entries(&self) -> &[ForkFilterEntry] {
        self.entries.as_slice()
    }

    /// Refuses a filter without an entry, an unlawful entry, entries out of order and two entries that share a row or touch.
    /// The proof covers all but the order, of which a derived comparison says nothing.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        all_kept(self.listed()) && out is Ok ==> self.lawful(),
        out matches Err(refusal) ==> refusal.raised_by(crate::errors::FORK_RANGE),
    ))]
    pub fn check(&self) -> Result<()> {
        if self.entries.is_empty() {
            return Err(Anomaly::from_code(crate::errors::FORK_RANGE, "A fork filter requires at least one entry"));
        }
        let mut at = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                at <= self.entries@.len(),
                all_kept(self.entries@) ==> forall|i: int| 0 <= i < at ==> (#[trigger] self.entries@[i]).lawful(),
            decreases self.entries@.len() - at,
        ))]
        while at < self.entries.len() {
            self.entries[at].check()?;
            at += 1;
        }
        let mut next = 1;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant 1 <= next, next <= self.entries@.len() || next == 1,
            decreases self.entries@.len() - next,
        ))]
        while next < self.entries.len() {
            if self.entries[next - 1] >= self.entries[next] {
                return Err(Anomaly::from_code(crate::errors::FORK_RANGE, "Fork filter entries must be sorted and distinct"));
            }
            next += 1;
        }
        if !are_disjoint(self.entries.as_slice()) {
            return Err(Anomaly::from_code(
                crate::errors::FORK_RANGE,
                "Fork filter entries of one table must select disjoint, non-adjacent rows",
            ));
        }
        Ok(())
    }
}

impl ForkScopeFilter {
    /// The filter of `entries` in canonical sorted order.
    pub(crate) fn new(mut entries: Vec<ForkFilterEntry>) -> Result<Self> {
        entries.sort_unstable();
        Self::from_ordered(entries)
    }

    pub(crate) fn from_ordered(entries: Vec<ForkFilterEntry>) -> Result<Self> {
        let filter = Self { entries };
        filter.check()?;
        Ok(filter)
    }

    /// The filter of every row of `table` at a member place of `family`.
    pub fn family(table: TableRef, family: &[u8]) -> Result<Self> {
        Self::new(vec![ForkFilterEntry::new(table, Selector::Family(family.to_vec()), None)?])
    }

    /// Canonical bytes of a fork selection for its digest and opening: compact JSON of the sorted entries.
    pub fn split_bytes(&self) -> Result<Vec<u8>> {
        self.check()?;
        serde_json::to_vec(self).map_err(|error| Anomaly::from_code(crate::errors::SPLIT_FILTER, error.to_string()))
    }

    pub fn from_split_bytes(bytes: &[u8]) -> Result<Self> {
        let filter: Self = serde_json::from_slice(bytes)
            .map_err(|error| Anomaly::from_code(crate::errors::SPLIT_FILTER, error.to_string()))?;
        if filter.split_bytes()?.as_slice() != bytes {
            return Err(Anomaly::from_code(crate::errors::SPLIT_FILTER, "A split filter has a noncanonical encoding"));
        }
        Ok(filter)
    }

    /// Whether some row of `table` can be selected.
    pub fn names_table(&self, table: &TableRef) -> bool {
        self.entries.iter().any(|entry| entry.table == *table)
    }

    /// Whether the row of `table` at storage key `key` ([`rtdb_value::place::row_key`]) is selected. A key that names
    /// no place is never selected.
    pub fn contains(&self, table: &TableRef, key: &[u8]) -> bool {
        let Some((place, id)) = split_key(key) else { return false };
        self.admits(table, place, id)
    }

    /// Rows, instant samples and their feed edits share one fork selection.
    pub fn admits(&self, table: &TableRef, place: &[u8], id: &[u8]) -> bool {
        self.entries.iter().any(|entry| entry.admits(table, place, id))
    }

    /// Whether the fork takes a summary over every row of `table` at `place`: a retained count or sum of rows that were
    /// erased or expired. It names no row, so it is taken only where the place is selected whole, and left out where no
    /// entry selects the place. Where an id range selects part of the place, neither is right: taking it would tell of rows
    /// the filter excludes, and leaving it out would make the child's retained count too low without saying so. The fork is
    /// refused there. The refusal names the table alone, which the filter itself names: whoever may fork the parent need
    /// not be able to read its places and groups.
    pub fn admits_summary(&self, table: &TableRef, place: &[u8]) -> Result<bool> {
        let mut selected = self.entries.iter().filter(|entry| entry.selects_place(table, place)).peekable();
        let any = selected.peek().is_some();
        let whole = selected.any(ForkFilterEntry::selects_whole_places);
        fork_filter_step::summary_answer(any, whole).ok_or_else(|| Anomaly::from_code(crate::errors::FORK_RANGE, format!(
            "An index of {table} retains counts of erased or expired rows, which a fork filter cannot split by row id. Select whole places")))
    }
}

#[cfg(test)]
mod tests {
    use rtdb_value::place::row_key;

    use super::*;

    fn table() -> TableRef { TableRef::new("app", "rows") }

    fn family(bytes: &[u8]) -> Selector { Selector::Family(bytes.to_vec()) }

    fn places(places: &[&[u8]]) -> Selector { Selector::Places(places.iter().map(|place| place.to_vec()).collect()) }

    fn entry(selector: Selector, ids: Option<(&[u8], Option<&[u8]>)>) -> ForkFilterEntry {
        let ids = ids.map(|(start, end)| ForkIdRange { start: start.to_vec(), end: end.map(<[u8]>::to_vec) });
        ForkFilterEntry { table: table(), selector, ids }
    }

    #[test]
    fn fork_filter_refuses_empty_overlapping_adjacent_and_malformed_entries() {
        assert_eq!(ForkScopeFilter::new(Vec::new()).unwrap_err().code.name, "rtdb/fork-range");
        assert_eq!(ForkIdRange::new(b"b".to_vec(), Some(b"b".to_vec())).unwrap_err().code.name, "rtdb/fork-range");
        assert_eq!(ForkIdRange::new(b"c".to_vec(), Some(b"b".to_vec())).unwrap_err().code.name, "rtdb/fork-range");

        for invalid in [
            vec![entry(family(b"a"), None), entry(family(b"a"), None)],
            vec![entry(family(b"a"), None), entry(places(&[b"a\0x"]), None)],
            vec![entry(places(&[b"p", b"q"]), None), entry(places(&[b"q"]), None)],
            vec![entry(places(&[b"p"]), None), entry(places(&[b"p"]), Some((b"a", None)))],
            vec![entry(places(&[b"p"]), Some((b"a", Some(b"c")))), entry(places(&[b"p"]), Some((b"b", Some(b"d"))))],
            vec![entry(places(&[b"p"]), Some((b"a", Some(b"b")))), entry(places(&[b"p"]), Some((b"b", Some(b"c"))))],
            vec![entry(places(&[b"p"]), Some((b"a", None))), entry(places(&[b"p"]), Some((b"z", None)))],
            vec![entry(family(b"a\0"), None)],
            vec![entry(places(&[]), None)],
            vec![ForkFilterEntry { table: TableRef::new("app", ""), ..entry(family(b"a"), None) }],
        ] {
            assert_eq!(ForkScopeFilter::new(invalid).unwrap_err().code.name, "rtdb/fork-range");
        }
    }

    #[test]
    fn fork_filter_selects_rows_by_table_place_and_id() {
        let filter = ForkScopeFilter::new(vec![
            entry(family(b"acct"), None),
            entry(places(&[b"home"]), Some((b"a", Some(b"b")))),
            entry(places(&[b"home"]), Some((b"z", None))),
        ]).unwrap();
        assert!(filter.contains(&table(), &row_key(b"acct", b"x")));
        assert!(filter.contains(&table(), &row_key(b"acct\0eu", b"x")));
        assert!(!filter.contains(&table(), &row_key(b"accts", b"x")));
        assert!(filter.contains(&table(), &row_key(b"home", b"a")));
        assert!(filter.contains(&table(), &row_key(b"home", b"a\xff")));
        assert!(!filter.contains(&table(), &row_key(b"home", b"b")));
        assert!(filter.contains(&table(), &row_key(b"home", b"z\xff")));
        assert!(!filter.contains(&table(), &row_key(b"elsewhere", b"a")));
        assert!(!filter.contains(&TableRef::new("app", "other"), &row_key(b"acct", b"x")));
        assert!(!filter.contains(&table(), b"\xff\xff"));
        for (place, id) in [(b"acct".as_slice(), b"x"), (b"accts", b"x"), (b"home", b"a"), (b"home", b"b")] {
            assert_eq!(filter.admits(&table(), place, id), filter.contains(&table(), &row_key(place, id)));
        }
        let other = ForkScopeFilter::new(vec![
            ForkFilterEntry { table: TableRef::new("app", "other"), ..entry(family(b"acct"), None) },
            entry(family(b"acct"), None),
        ]);
        assert!(other.is_ok(), "entries of two tables never overlap");
    }

    #[test]
    fn a_summary_of_a_place_is_taken_whole_left_out_or_refused() {
        let filter = ForkScopeFilter::new(vec![
            entry(places(&[b"home"]), Some((b"b", Some(b"d")))), entry(places(&[b"open"]), Some((b"", None))),
            entry(family(b"acct"), None),
        ]).unwrap();
        assert!(filter.admits_summary(&table(), b"acct").unwrap());
        assert!(filter.admits_summary(&table(), b"open").unwrap(), "the range of every id");
        assert!(!filter.admits_summary(&table(), b"away").unwrap());
        assert!(!filter.admits_summary(&TableRef::new("app", "other"), b"home").unwrap());
        let refused = filter.admits_summary(&table(), b"home").unwrap_err();
        assert_eq!(refused.code, crate::errors::FORK_RANGE);
        assert!(!format!("{refused:?}").contains("home"), "the refusal names no place");
    }

    #[test]
    fn fork_filter_split_bytes_are_the_sorted_canonical_typed_form() {
        let filter = ForkScopeFilter::new(vec![entry(family(b"b"), None), entry(places(&[b"a"]), Some((b"1", None)))]).unwrap();
        let canonical = filter.split_bytes().unwrap();
        assert_eq!(
            canonical,
            br#"{"entries":[{"table":{"schema":"app","table":"rows"},"selector":{"places":[[97]]},"ids":{"start":[49],"end":null}},{"table":{"schema":"app","table":"rows"},"selector":{"family":[98]},"ids":null}]}"#,
        );
        assert_eq!(ForkScopeFilter::from_split_bytes(&canonical).unwrap(), filter);

        for invalid in [
            br#"{"ranges":[{"start":[97],"end":null}]}"#.as_slice(),
            br#"{"entries":[]}"#.as_slice(),
            br#"{"entries":[{"table":{"schema":"app","table":"rows"},"selector":{"family":[98]}}]}"#.as_slice(),
            br#"{"entries": [{"table":{"schema":"app","table":"rows"},"selector":{"family":[98]},"ids":null}]}"#.as_slice(),
            br#"{"entries":[{"table":{"schema":"app","table":"rows"},"selector":{"family":[98]},"ids":null},{"table":{"schema":"app","table":"rows"},"selector":{"places":[[97]]},"ids":null}]}"#.as_slice(),
            br#"{"entries":[{"table":{"schema":"app","table":"rows"},"selector":{"family":[98]},"ids":null}],"extra":1}"#.as_slice(),
        ] {
            assert_eq!(ForkScopeFilter::from_split_bytes(invalid).unwrap_err().code.name, "rtdb/split-filter");
        }
    }
}
