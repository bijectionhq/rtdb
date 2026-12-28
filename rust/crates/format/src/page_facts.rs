//! How the summary of a page is made from its rows, and how its flags are read back.
//!
//! A [`PageFold`] sees each row once and keeps what holds of all of them. What it finishes with describes those rows
//! (`zone_skip::describes`), which is the premise under which a read may pass over the page. Only a put has units and a
//! label that a skip may count on: a delete or an erase that is passed over would uncover what it removed.
//! `verification/verus/page_facts` mounts this file.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::algebra::join::join;
use rtdb_value::lex_native::compare;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::label_slots::Stems;
#[cfg(verus_keep_ghost)]
use crate::label_slots::holds;
use rtdb_storage_encoding::tag_marks::{Tag, joined, tag_mark};
#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::tag_marks::{mark, unions};
use crate::zone_skip::{PageFacts, UnitTag};
#[cfg(verus_keep_ghost)]
use crate::zone_skip::{Names, Row, covers_row, describes};

/// Page carries `all_erased_before_epoch = Some(..)`.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const FLAG_HAS_ALL_ERASED_BEFORE_EPOCH: u8 = 0x01;
/// Page contains at least one row without an explicit label/place, or a non-Put control event
/// (`Delete`, `Erase`, `Redacted`). Scope pruning conservatively admits such pages so there
/// are never false negatives on deletes, erases, or public rows.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const FLAG_HAS_UNLABELED_OR_CONTROL: u8 = 0x02;
/// Every row on the page carries at least one erasure-unit attachment.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const FLAG_ALL_ROWS_UNIT_BOUND: u8 = 0x04;
/// Bits in `erasure_unit_bloom` are exact collision-free interned slot IDs (`0..64`).
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const FLAG_EXACT_UNIT_BITSET: u8 = 0x08;
/// Page holds zero rows.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const FLAG_EMPTY_PAGE: u8 = 0x10;
/// Every row on the page shares a common erasure unit committed via `single_unit_salted_tag`.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const FLAG_SINGLE_UNIT_TAG: u8 = 0x20;
/// `label_bloom_or_bitset` hashes row `_key_prefix` bytes (`label_column == None`) rather than a declared visibility column.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const FLAG_PLACE_LABELS: u8 = 0x40;

/// What a row is to the summary of its page.
#[derive(Clone, Copy)]
pub enum Seen<'a> {
    /// `units` are the digests of the units that the row belongs to.
    Put { label: Option<&'a Tag>, units: &'a [Tag] },
    /// A delete or a redacted row.
    Control,
    /// It covers all valid time.
    Erase,
}

/// What holds of every row seen so far.
pub struct PageFold {
    empty: bool,
    first: i64,
    last: i64,
    labelled: bool,
    marks: u64,
    /// The label of each row, once for rows of one label that follow each other.
    labels: Vec<Tag>,
    bound: bool,
    /// The units that every row has.
    common: Stems,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Units by their digests and labels by their salted tags.
pub type TaggedRow = Row<Seq<u8>, Seq<u8>>;

pub open spec fn names_of(tags: Seq<Tag>) -> Seq<Seq<u8>> { Seq::new(tags.len(), |i: int| tags[i]@) }

pub open spec fn row_of(from: i64, to: i64, seen: Seen) -> TaggedRow {
    match seen {
        Seen::Put { label, units } => Row {
            from: from as int, to: to as int, erased_at: None, units: names_of(units@),
            label: match label { Some(tag) => Some(tag@), None => None },
        },
        Seen::Control => Row { from: from as int, to: to as int, erased_at: None, units: Seq::empty(), label: None },
        Seen::Erase => Row { from: i64::MIN as int, to: i64::MAX as int, erased_at: None, units: Seq::empty(), label: None },
    }
}

pub open spec fn marked(marks: u64, label: Seq<u8>) -> bool { marks & mark(label[0]) == mark(label[0]) }

/// The label of each row has its mark.
pub open spec fn labels_marked(marks: u64, rows: Seq<TaggedRow>) -> bool {
    forall|i: int| 0 <= i < rows.len() ==> ((#[trigger] rows[i]).label matches Some(label) ==> marked(marks, label))
}

/// `held` has the label of each row.
pub open spec fn labels_held(held: Seq<Tag>, rows: Seq<TaggedRow>) -> bool {
    forall|i: int| 0 <= i < rows.len() ==> ((#[trigger] rows[i]).label matches Some(label) ==> holds(held, label))
}

/// The times of the row lie from `first` to before `last`, it has a label if all are `labelled`, and it has one of
/// `units` where there are any.
pub open spec fn known_of(row: TaggedRow, first: i64, last: i64, labelled: bool, units: Seq<Tag>) -> bool {
    &&& first <= row.from && row.to <= last
    &&& labelled ==> row.label is Some
    &&& units.len() > 0 ==> exists|k: int| 0 <= k < units.len() && row.units.contains((#[trigger] units[k])@)
}

proof fn a_pushed_label_joins_the_rest(tags: Seq<Tag>, tag: Tag)
    ensures
        holds(tags.push(tag), tag@),
        forall|other: Seq<u8>| #[trigger] holds(tags, other) ==> holds(tags.push(tag), other),
{
    let all = tags.push(tag);
    assert(all[tags.len() as int]@ == tag@);
    assert forall|other: Seq<u8>| #[trigger] holds(tags, other) implies holds(all, other) by {
        let i = choose|i: int| 0 <= i < tags.len() && (#[trigger] tags[i])@ == other;
        assert(all[i]@ == other);
    }
}

proof fn a_held_tag_is_named(tags: Seq<Tag>, tag: Seq<u8>)
    requires holds(tags, tag),
    ensures names_of(tags).contains(tag),
{
    let i = choose|i: int| 0 <= i < tags.len() && (#[trigger] tags[i])@ == tag;
    assert(names_of(tags)[i] == tag);
}

proof fn marks_only_grow(held: u64, more: u64)
    ensures
        forall|low: u64| #[trigger] (held & low) == low ==> join(unions(), held, more) & low == low,
        join(unions(), held, more) & more == more,
{
    assert forall|low: u64| #[trigger] (held & low) == low implies join(unions(), held, more) & low == low by {
        assert(held & low == low ==> (held | more) & low == low) by (bit_vector);
    }
    assert((held | more) & more == more) by (bit_vector);
}

proof fn each_flag_reads_back(a: u8, b: u8, c: u8, d: u8, e: u8, f: u8, g: u8)
    requires
        a == 0 || a == 1, b == 0 || b == 2, c == 0 || c == 4, d == 0 || d == 8,
        e == 0 || e == 16, f == 0 || f == 32, g == 0 || g == 64,
    ensures
        (a | b | c | d | e | f | g) & 1 == a, (a | b | c | d | e | f | g) & 2 == b, (a | b | c | d | e | f | g) & 4 == c,
        (a | b | c | d | e | f | g) & 8 == d, (a | b | c | d | e | f | g) & 16 == e, (a | b | c | d | e | f | g) & 32 == f,
        (a | b | c | d | e | f | g) & 64 == g,
{
    assert((a == 0u8 || a == 1u8) && (b == 0u8 || b == 2u8) && (c == 0u8 || c == 4u8) && (d == 0u8 || d == 8u8)
        && (e == 0u8 || e == 16u8) && (f == 0u8 || f == 32u8) && (g == 0u8 || g == 64u8)
        ==> (a | b | c | d | e | f | g) & 1u8 == a && (a | b | c | d | e | f | g) & 2u8 == b
            && (a | b | c | d | e | f | g) & 4u8 == c && (a | b | c | d | e | f | g) & 8u8 == d
            && (a | b | c | d | e | f | g) & 16u8 == e && (a | b | c | d | e | f | g) & 32u8 == f
            && (a | b | c | d | e | f | g) & 64u8 == g) by (bit_vector);
}

impl PageFold {
    pub closed spec fn well(self) -> bool { self.common.well() }

    pub closed spec fn covers_one(self, row: TaggedRow) -> bool {
        &&& self.first <= row.from && row.to <= self.last
        &&& self.labelled ==> row.label is Some
        &&& row.label matches Some(label) ==> marked(self.marks, label) && holds(self.labels@, label)
        &&& self.bound ==> exists|unit: Seq<u8>| #[trigger] row.units.contains(unit)
        &&& forall|k: int| 0 <= k < self.common.list().len() ==> row.units.contains((#[trigger] self.common.list()[k])@)
    }

    /// `rows` are the rows seen so far.
    pub closed spec fn covers(self, rows: Seq<TaggedRow>) -> bool {
        &&& self.empty == (rows.len() == 0)
        &&& forall|i: int| 0 <= i < rows.len() ==> self.covers_one(#[trigger] rows[i])
    }

    /// Another row leaves what held of the rows before it.
    proof fn still_covers(self, next: Self, row: TaggedRow)
        requires
            self.covers_one(row), next.first <= self.first, self.last <= next.last,
            next.labelled ==> self.labelled, next.bound ==> self.bound,
            forall|low: u64| #[trigger] (self.marks & low) == low ==> next.marks & low == low,
            forall|label: Seq<u8>| #[trigger] holds(self.labels@, label) ==> holds(next.labels@, label),
            forall|unit: Seq<u8>| #[trigger] holds(next.common.list(), unit) ==> holds(self.common.list(), unit),
        ensures next.covers_one(row),
    {
        if let Some(label) = row.label {
            assert(self.marks & mark(label[0]) == mark(label[0]));
            assert(holds(self.labels@, label));
        }
        assert forall|k: int| 0 <= k < next.common.list().len() implies
            row.units.contains((#[trigger] next.common.list()[k])@) by {
            let unit = next.common.list()[k]@;
            assert(holds(next.common.list(), unit));
            let place = choose|i: int| 0 <= i < self.common.list().len() && (#[trigger] self.common.list()[i])@ == unit;
            assert(row.units.contains(self.common.list()[place]@));
        }
    }
}

/// `flags` say what `page` does, and whether its labels are places.
pub open spec fn reads_as(flags: u8, page: PageFacts, places: bool) -> bool {
    &&& (flags & 1u8 != 0) == (page.erased_before is Some)
    &&& (flags & 2u8 == 0) == page.labelled
    &&& (flags & 4u8 != 0) == page.bound
    &&& (flags & 8u8 != 0) == (page.slots is Some)
    &&& (flags & 16u8 != 0) == page.empty
    &&& (flags & 32u8 != 0) == (page.common is Some)
    &&& (flags & 64u8 != 0) == places
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PageFold {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.well(), out.covers(Seq::<TaggedRow>::empty())))]
    pub fn new() -> PageFold {
        PageFold {
            empty: true, first: i64::MAX, last: i64::MIN, labelled: true, marks: 0, labels: Vec::new(), bound: true,
            common: Stems::new(),
        }
    }

    /// No row was seen.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|rows: Seq<TaggedRow>| #[trigger] self.covers(rows) ==> out == (rows.len() == 0),
    ))]
    pub fn is_empty(&self) -> bool { self.empty }

    /// One more row, valid from `from` to before `to`.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).well(),
        ensures
            final(self).well(),
            forall|rows: Seq<TaggedRow>| #[trigger] old(self).covers(rows)
                ==> final(self).covers(rows.push(row_of(from, to, seen))),
    ))]
    pub fn observe(&mut self, from: i64, to: i64, seen: Seen<'_>) {
        let (first, last) = match seen {
            Seen::Erase => (i64::MIN, i64::MAX),
            _ => (from, to),
        };
        let (label, units) = match seen {
            Seen::Put { label, units } => (label, Some(units)),
            _ => (None, None),
        };
        if first < self.first { self.first = first; }
        if last > self.last { self.last = last; }
        match label {
            Some(tag) => {
                let more = tag_mark(tag);
                #[cfg(verus_keep_ghost)]
                proof! { marks_only_grow(self.marks, more); }
                self.marks = joined(self.marks, more);
                let count = self.labels.len();
                let repeated = count > 0
                    && matches!(compare(self.labels[count - 1].as_slice(), tag.as_slice()), Ordering::Equal);
                #[cfg(verus_keep_ghost)]
                proof! {
                    a_pushed_label_joins_the_rest(self.labels@, *tag);
                    if repeated { assert(self.labels@[count - 1]@ == tag@); }
                }
                if !repeated { self.labels.push(*tag); }
            }
            None => { self.labelled = false; }
        }
        match units {
            Some(units) => {
                self.common = if self.empty { Stems::of(units) } else { self.common.shared(units) };
                if units.is_empty() { self.bound = false; }
            }
            None => {
                self.common = Stems::new();
                self.bound = false;
            }
        }
        self.empty = false;
        #[cfg(verus_keep_ghost)]
        proof! {
            let row = row_of(from, to, seen);
            assert(self.covers_one(row)) by {
                if let Some(units) = units {
                    if units@.len() > 0 {
                        assert(names_of(units@)[0] == units@[0]@);
                        assert(row.units.contains(units@[0]@));
                    }
                    assert forall|k: int| 0 <= k < self.common.list().len() implies
                        row.units.contains((#[trigger] self.common.list()[k])@) by {
                        let unit = self.common.list()[k]@;
                        assert(holds(self.common.list(), unit));
                        a_held_tag_is_named(units@, unit);
                    }
                }
            }
            assert forall|rows: Seq<TaggedRow>| #[trigger] old(self).covers(rows) implies self.covers(rows.push(row)) by {
                let all = rows.push(row);
                assert forall|i: int| 0 <= i < all.len() implies self.covers_one(#[trigger] all[i]) by {
                    if i < rows.len() {
                        assert(all[i] == rows[i]);
                        old(self).still_covers(*self, rows[i]);
                    }
                }
            }
        }
    }

    /// The marks of the rows' labels.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|rows: Seq<TaggedRow>| #[trigger] self.covers(rows) ==> labels_marked(out, rows),
    ))]
    pub fn marks(&self) -> u64 {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|rows: Seq<TaggedRow>| #[trigger] self.covers(rows) implies labels_marked(self.marks, rows) by {
                assert forall|i: int| 0 <= i < rows.len() implies
                    ((#[trigger] rows[i]).label matches Some(label) ==> marked(self.marks, label)) by {
                    assert(self.covers_one(rows[i]));
                }
            }
        }
        self.marks
    }

    /// The rows' labels.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.well(),
        forall|rows: Seq<TaggedRow>| #[trigger] self.covers(rows) ==> labels_held(out.list(), rows),
    ))]
    pub fn labels(&self) -> Stems {
        let labels = Stems::of(self.labels.as_slice());
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|rows: Seq<TaggedRow>| #[trigger] self.covers(rows) implies labels_held(labels.list(), rows) by {
                assert forall|i: int| 0 <= i < rows.len() implies
                    ((#[trigger] rows[i]).label matches Some(label) ==> holds(labels.list(), label)) by {
                    assert(self.covers_one(rows[i]));
                }
            }
        }
        labels
    }

    /// What the page's summary says of the rows. `tag` names a unit in the summary.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires forall|unit: &Tag| #[trigger] call_requires(tag, (unit,)),
        ensures
            out.slots is None, out.erased_before is None,
            forall|names: Names<Seq<u8>>, rows: Seq<TaggedRow>|
                self.covers(rows)
                && (forall|unit: &Tag, name: UnitTag| #[trigger] call_ensures(tag, (unit,), name) ==> (names.tag)(unit@) == name)
                ==> #[trigger] describes(out, names, rows),
    ))]
    pub fn finish<T: Fn(&Tag) -> UnitTag>(&self, tag: T) -> PageFacts {
        let common = if self.common.len() > 0 { Some(tag(&self.common.as_slice()[0])) } else { None };
        let page = PageFacts {
            empty: self.empty, first: self.first, last: self.last, erased_before: None, bound: self.bound, slots: None, common,
            labelled: self.labelled,
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|names: Names<Seq<u8>>, rows: Seq<TaggedRow>|
                self.covers(rows)
                && (forall|unit: &Tag, name: UnitTag| #[trigger] call_ensures(tag, (unit,), name) ==> (names.tag)(unit@) == name)
                implies #[trigger] describes(page, names, rows) by {
                assert forall|i: int| 0 <= i < rows.len() implies covers_row(page, names, #[trigger] rows[i]) by {
                    assert(self.covers_one(rows[i]));
                    if self.common.list().len() > 0 {
                        assert(rows[i].units.contains(self.common.list()[0]@));
                    }
                }
            }
        }
        page
    }
}

/// The summary of some rows that were not seen one by one (`known_of` says what is known of them). They have a unit in
/// common only where there is just one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|unit: &Tag| #[trigger] call_requires(tag, (unit,)),
    ensures
        out.slots is None, out.erased_before is None, !out.empty,
        forall|names: Names<Seq<u8>>, rows: Seq<TaggedRow>|
            (forall|i: int| 0 <= i < rows.len() ==> known_of(#[trigger] rows[i], first, last, labelled, units@))
            && (forall|unit: &Tag, name: UnitTag| #[trigger] call_ensures(tag, (unit,), name) ==> (names.tag)(unit@) == name)
            ==> #[trigger] describes(out, names, rows),
))]
pub fn facts_of_known<T: Fn(&Tag) -> UnitTag>(first: i64, last: i64, labelled: bool, units: &[Tag], tag: T) -> PageFacts {
    let common = if units.len() == 1 { Some(tag(&units[0])) } else { None };
    let page = PageFacts {
        empty: false, first, last, erased_before: None, bound: units.len() > 0, slots: None, common, labelled,
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|names: Names<Seq<u8>>, rows: Seq<TaggedRow>|
            (forall|i: int| 0 <= i < rows.len() ==> known_of(#[trigger] rows[i], first, last, labelled, units@))
            && (forall|unit: &Tag, name: UnitTag| #[trigger] call_ensures(tag, (unit,), name) ==> (names.tag)(unit@) == name)
            implies #[trigger] describes(page, names, rows) by {
            assert forall|i: int| 0 <= i < rows.len() implies covers_row(page, names, #[trigger] rows[i]) by {
                assert(known_of(rows[i], first, last, labelled, units@));
                if units@.len() > 0 {
                    let k = choose|k: int| 0 <= k < units@.len() && rows[i].units.contains((#[trigger] units@[k])@);
                    assert(rows[i].units.contains(units@[k]@));
                }
            }
        }
    }
    page
}

/// The flags of a page's summary. `places` tells that its labels are the rows' places.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures reads_as(out, *page, places)))]
pub fn flags_of(page: &PageFacts, places: bool) -> u8 {
    let erased = if page.erased_before.is_some() { FLAG_HAS_ALL_ERASED_BEFORE_EPOCH } else { 0 };
    let unlabelled = if page.labelled { 0 } else { FLAG_HAS_UNLABELED_OR_CONTROL };
    let bound = if page.bound { FLAG_ALL_ROWS_UNIT_BOUND } else { 0 };
    let exact = if page.slots.is_some() { FLAG_EXACT_UNIT_BITSET } else { 0 };
    let empty = if page.empty { FLAG_EMPTY_PAGE } else { 0 };
    let common = if page.common.is_some() { FLAG_SINGLE_UNIT_TAG } else { 0 };
    let places = if places { FLAG_PLACE_LABELS } else { 0 };
    #[cfg(verus_keep_ghost)]
    proof! { each_flag_reads_back(erased, unlabelled, bound, exact, empty, common, places); }
    erased | unlabelled | bound | exact | empty | common | places
}

/// What a stored summary says of its page. `units` are the marks of the page's units, and slots where the flags say so.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.first == first, out.last == last, out.erased_before == erased_before, out.common == common,
    out.empty == (flags & 16u8 != 0), out.bound == (flags & 4u8 != 0), out.labelled == (flags & 2u8 == 0),
    out.slots == (if flags & 8u8 != 0 { Some(units) } else { None::<u64> }),
))]
pub fn facts_of(flags: u8, first: i64, last: i64, erased_before: Option<u64>, units: u64, common: Option<UnitTag>) -> PageFacts {
    PageFacts {
        empty: flags & FLAG_EMPTY_PAGE != 0,
        first,
        last,
        erased_before,
        bound: flags & FLAG_ALL_ROWS_UNIT_BOUND != 0,
        slots: if flags & FLAG_EXACT_UNIT_BITSET != 0 { Some(units) } else { None },
        common,
        labelled: flags & FLAG_HAS_UNLABELED_OR_CONTROL == 0,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_page_keeps_only_what_holds_of_all_its_rows() {
        let (a, b, c) = ([1; 32], [2; 32], [3; 32]);
        let name = |unit: &Tag| [unit[0]; 16];
        let mut fold = PageFold::new();
        assert!(fold.is_empty());
        fold.observe(10, 20, Seen::Put { label: Some(&a), units: &[c, b, a] });
        fold.observe(5, 8, Seen::Put { label: Some(&b), units: &[c, b] });
        let page = fold.finish(name);
        assert_eq!((page.empty, page.first, page.last, page.bound, page.labelled), (false, 5, 20, true, true));
        assert_eq!((page.common, fold.marks()), (Some([2; 16]), 0b110));
        fold.observe(5, 8, Seen::Put { label: Some(&b), units: &[c, b] });
        fold.observe(5, 8, Seen::Put { label: Some(&a), units: &[c, b] });
        assert_eq!(fold.labels().as_slice(), [a, b]);

        fold.observe(6, 7, Seen::Put { label: None, units: &[a] });
        let page = fold.finish(name);
        assert_eq!((page.bound, page.common, page.labelled), (true, None, false));

        fold.observe(6, 7, Seen::Control);
        assert!(!fold.finish(name).bound);
        fold.observe(6, 7, Seen::Erase);
        let page = fold.finish(name);
        assert_eq!((page.first, page.last), (i64::MIN, i64::MAX));
    }

    #[test]
    fn rows_that_were_not_seen_share_a_unit_only_where_there_is_one() {
        let (a, b) = ([1; 32], [2; 32]);
        let known = |labelled, units: &[Tag]| {
            let page = facts_of_known(3, 9, labelled, units, |unit| [unit[0]; 16]);
            assert_eq!((page.empty, page.first, page.last), (false, 3, 9));
            (flags_of(&page, false), page.common)
        };
        assert_eq!(known(false, &[]), (FLAG_HAS_UNLABELED_OR_CONTROL, None));
        assert_eq!(known(true, &[a]), (FLAG_ALL_ROWS_UNIT_BOUND | FLAG_SINGLE_UNIT_TAG, Some([1; 16])));
        assert_eq!(known(true, &[a, b]), (FLAG_ALL_ROWS_UNIT_BOUND, None));
        assert_eq!(known(true, &[a, a]), (FLAG_ALL_ROWS_UNIT_BOUND, None));
    }

    #[test]
    fn a_delete_clears_the_unit_that_the_rows_before_it_share() {
        let unit = [7; 32];
        let mut fold = PageFold::new();
        fold.observe(0, 1, Seen::Put { label: Some(&unit), units: &[unit] });
        fold.observe(0, 1, Seen::Control);
        fold.observe(0, 1, Seen::Put { label: Some(&unit), units: &[unit] });
        let page = fold.finish(|_| [0; 16]);
        assert_eq!((page.bound, page.common, page.labelled), (false, None, false));
    }
}
