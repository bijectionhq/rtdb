//! The summary of one page as its writer makes it, and what an erasure scan reads in it.
//!
//! The rows go through a [`PageFold`], and the units of all of them, of deletes too, into one set of marks. A scan that
//! looks for the rows of a unit passes over a page only where the marks of the page miss the unit.
//! `verification/verus/zone_compiled` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use {
    crate::{page_facts::{TaggedRow, labels_marked}, zone_skip::{Names, describes}},
    vstd::prelude::*,
};

use super::entry::PageZoneMap;
use crate::{
    page_facts::{
        FLAG_ALL_ROWS_UNIT_BOUND, FLAG_EMPTY_PAGE, FLAG_EXACT_UNIT_BITSET, FLAG_HAS_UNLABELED_OR_CONTROL, PageFold,
        facts_of, flags_of,
    },
    zone_skip::{PageFacts, UnitTag},
};
use rtdb_storage_encoding::tag_marks::{Tag, joined, meet};

#[cfg(verus_keep_ghost)]
verus! {

/// What a summary says of all rows of its page.
pub open spec fn stated(page: PageZoneMap) -> PageFacts {
    PageFacts {
        empty: page.flags & 16u8 != 0, first: page.min_valid_from, last: page.max_valid_to,
        erased_before: page.all_erased_before_epoch, bound: page.flags & 4u8 != 0,
        slots: if page.flags & 8u8 != 0 { Some(page.erasure_unit_bloom) } else { None },
        common: page.single_unit_salted_tag, labelled: page.flags & 2u8 == 0,
    }
}

pub open spec fn has_all(marks: u64, more: u64) -> bool { marks & more == more }

/// The mark that `mark_of` gives `unit` is one of `marks`.
pub open spec fn raised<F: Fn(&Tag) -> u64>(mark_of: F, unit: Tag, marks: u64) -> bool {
    exists|more: u64| #[trigger] call_ensures(mark_of, (&unit,), more) && has_all(marks, more)
}

proof fn a_join_has_both(held: u64, more: u64)
    ensures
        has_all(held | more, more),
        forall|low: u64| has_all(held, low) ==> #[trigger] has_all(held | more, low),
{
    assert((held | more) & more == more) by (bit_vector);
    assert forall|low: u64| has_all(held, low) implies #[trigger] has_all(held | more, low) by {
        assert(held & low == low ==> (held | more) & low == low) by (bit_vector);
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PageZoneMap {
    /// Constructs a zone map representing an empty page.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        stated(out).empty,
        forall|names: Names<Seq<u8>>, rows: Seq<TaggedRow>| rows.len() == 0 ==> #[trigger] describes(stated(out), names, rows),
    ))]
    pub fn empty() -> Self {
        #[cfg(verus_keep_ghost)]
        proof! { assert(16u8 & 16u8 != 0u8) by (bit_vector); }
        Self {
            label_bloom_or_bitset: 0,
            erasure_unit_bloom: 0,
            all_erased_before_epoch: None,
            min_valid_from: i64::MAX,
            max_valid_to: i64::MIN,
            flags: FLAG_EMPTY_PAGE,
            single_unit_salted_tag: None,
        }
    }

    /// Constructs a conservative zone map that matches every query (zero false negatives).
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|names: Names<Seq<u8>>, rows: Seq<TaggedRow>|
            (forall|i: int| 0 <= i < rows.len() ==> i64::MIN <= (#[trigger] rows[i]).from && rows[i].to <= i64::MAX)
            ==> #[trigger] describes(stated(out), names, rows) && labels_marked(out.label_bloom_or_bitset, rows),
        forall|mark: u64| #[trigger] has_all(out.erasure_unit_bloom, mark),
    ))]
    pub fn conservative_all() -> Self {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(2u8 & 16u8 == 0u8 && 2u8 & 4u8 == 0u8 && 2u8 & 8u8 == 0u8 && 2u8 & 2u8 != 0u8) by (bit_vector);
            assert forall|mark: u64| #[trigger] has_all(u64::MAX, mark) by {
                assert(0xffff_ffff_ffff_ffffu64 & mark == mark) by (bit_vector);
            }
            assert forall|rows: Seq<TaggedRow>| #[trigger] labels_marked(u64::MAX, rows) by {
                assert forall|i: int| 0 <= i < rows.len() implies
                    ((#[trigger] rows[i]).label matches Some(label) ==> crate::page_facts::marked(u64::MAX, label)) by {
                    if let Some(label) = rows[i].label { assert(has_all(u64::MAX, rtdb_storage_encoding::tag_marks::mark(label[0]))); }
                }
            }
        }
        Self {
            label_bloom_or_bitset: u64::MAX,
            erasure_unit_bloom: u64::MAX,
            all_erased_before_epoch: None,
            min_valid_from: i64::MIN,
            max_valid_to: i64::MAX,
            flags: FLAG_HAS_UNLABELED_OR_CONTROL,
            single_unit_salted_tag: None,
        }
    }

    /// What this summary says of all rows of its page.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == stated(*self)))]
    pub(super) fn facts(&self) -> PageFacts {
        facts_of(
            self.flags, self.min_valid_from, self.max_valid_to, self.all_erased_before_epoch, self.erasure_unit_bloom,
            self.single_unit_salted_tag,
        )
    }
}

/// The summary of the rows that `fold` saw. `units` are the marks of their units, `places` tells that their labels are
/// places, and `tag` names a unit in the summary.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|unit: &Tag| #[trigger] call_requires(tag, (unit,)),
    ensures
        forall|names: Names<Seq<u8>>, rows: Seq<TaggedRow>|
            fold.covers(rows)
            && (forall|unit: &Tag, name: UnitTag| #[trigger] call_ensures(tag, (unit,), name) ==> (names.tag)(unit@) == name)
            ==> #[trigger] describes(stated(out), names, rows) && labels_marked(out.label_bloom_or_bitset, rows),
        !stated(out).empty ==> out.erasure_unit_bloom == units && (out.flags & 64u8 != 0) == places,
))]
pub(super) fn summary_of<T: Fn(&Tag) -> UnitTag>(fold: &PageFold, units: u64, places: bool, tag: T) -> PageZoneMap {
    if fold.is_empty() { return PageZoneMap::empty(); }
    let page = fold.finish(tag);
    let out = PageZoneMap {
        label_bloom_or_bitset: fold.marks(),
        erasure_unit_bloom: units,
        all_erased_before_epoch: page.erased_before,
        min_valid_from: page.first,
        max_valid_to: page.last,
        flags: flags_of(&page, places),
        single_unit_salted_tag: page.common,
    };
    #[cfg(verus_keep_ghost)]
    proof! { assert(stated(out) == page); }
    out
}

/// The marks of a page's units with those of one more row. `units` are `None` where the row has units that nobody can
/// read: it may have any.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|unit: &Tag| #[trigger] call_requires(mark_of, (unit,)),
    ensures
        forall|low: u64| has_all(held, low) ==> #[trigger] has_all(out, low),
        match units {
            Some(units) => forall|i: int| 0 <= i < units@.len() ==> raised(mark_of, #[trigger] units@[i], out),
            None => forall|mark: u64| #[trigger] has_all(out, mark),
        },
))]
pub(super) fn with_units<F: Fn(&Tag) -> u64>(held: u64, units: Option<&[Tag]>, mark_of: F) -> u64 {
    let units = match units {
        Some(units) => units,
        None => {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|mark: u64| #[trigger] has_all(u64::MAX, mark) by {
                    assert(0xffff_ffff_ffff_ffffu64 & mark == mark) by (bit_vector);
                }
            }
            return u64::MAX;
        }
    };
    let mut marks = held;
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= units@.len(),
            forall|unit: &Tag| #[trigger] call_requires(mark_of, (unit,)),
            forall|low: u64| has_all(held, low) ==> #[trigger] has_all(marks, low),
            forall|i: int| 0 <= i < at ==> raised(mark_of, #[trigger] units@[i], marks),
        decreases units@.len() - at,
    ))]
    while at < units.len() {
        let more = mark_of(&units[at]);
        let next = joined(marks, more);
        #[cfg(verus_keep_ghost)]
        proof! {
            a_join_has_both(marks, more);
            assert(next == marks | more);
            assert forall|i: int| 0 <= i < at + 1 implies raised(mark_of, #[trigger] units@[i], next) by {
                if i < at {
                    let mark = choose|mark: u64| #[trigger] call_ensures(mark_of, (&units@[i],), mark) && has_all(marks, mark);
                    assert(has_all(next, mark));
                } else {
                    assert(call_ensures(mark_of, (&units@[i],), more));
                }
            }
        }
        marks = next;
        at += 1;
    }
    marks
}

/// Whether a row of the page may belong to a unit whose mark is in `wanted`. A page that names no unit but states that its
/// rows have one contradicts itself, so it is read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out ==> stated(*page).empty || forall|unit: u64| unit != 0 && #[trigger] has_all(page.erasure_unit_bloom, unit)
        ==> !has_all(wanted, unit),
))]
pub(super) fn may_hold(page: &PageZoneMap, wanted: u64) -> bool {
    if page.flags & FLAG_EMPTY_PAGE != 0 { return false; }
    let held = page.erasure_unit_bloom;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|unit: u64| unit != 0 && #[trigger] has_all(held, unit) && has_all(wanted, unit) implies held & wanted != 0 by {
            assert(unit != 0u64 && held & unit == unit && wanted & unit == unit ==> held & wanted != 0u64) by (bit_vector);
        }
        assert(held == 0u64 ==> held & wanted == 0u64) by (bit_vector);
    }
    if held == 0 { return page.flags & FLAG_ALL_ROWS_UNIT_BOUND != 0 || page.single_unit_salted_tag.is_some(); }
    if page.flags & FLAG_EXACT_UNIT_BITSET != 0 { return true; }
    meet(held, wanted)
}
