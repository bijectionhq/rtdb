//! Whether a read may pass over a page unopened: the one decision, from the page's summary and the read's question.
//!
//! A skipped page loses its rows silently, so a page is skipped only where no row in it can answer. The law
//! `a_skipped_page_has_no_answer` in `verification/verus/zone_skip` says that over the rows themselves: a page that
//! describes its rows ([`describes`]) and is skipped holds none that [`answers`] the question. `page_facts` makes such a
//! summary. An opened page may still hold no answer.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub type UnitTag = [u8; 16];

/// Exact outcome of asking a page's summary.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ZoneMapDecision {
    /// Page may contain matching readable rows and must be opened.
    MayMatch,
    /// Page is empty.
    SkipEmpty,
    /// Page has zero intersection with the reader's IFC clearance bitset.
    SkipLabelClearance,
    /// Page's `[min_valid_from, max_valid_to)` bounds do not intersect the requested valid-time window.
    SkipValidTime,
    /// Every row on the page belongs to closed/erased units or was erased before the query epoch.
    SkipAllErased,
}

/// What a page's summary says of all its rows.
pub struct PageFacts {
    pub empty: bool,
    /// No row's valid time starts earlier.
    pub first: i64,
    /// No row's valid time ends later.
    pub last: i64,
    /// Every row was erased at or before this epoch.
    pub erased_before: Option<u64>,
    /// Every row has a unit.
    pub bound: bool,
    /// The slots of all units, where each unit has a slot of its own.
    pub slots: Option<u64>,
    /// The tag of a unit that every row has.
    pub common: Option<UnitTag>,
    /// Every row has a label.
    pub labelled: bool,
}

/// What a read asks, except for its labels and its closed units, which it answers for itself.
pub struct Asked {
    /// The valid time asked for, from its start to before its end.
    pub window: Option<(i64, i64)>,
    pub epoch: Option<u64>,
    /// The slots of closed units.
    pub closed_slots: Option<u64>,
}

#[cfg(verus_keep_ghost)]
verus! {

pub ghost struct Row<U, L> {
    pub from: int,
    pub to: int,
    pub erased_at: Option<u64>,
    pub units: Seq<U>,
    pub label: Option<L>,
}

/// The whole of a read's question. `closed` are the units whose rows are gone, and `allowed` the labels it may see.
pub ghost struct Question<U, L> {
    pub window: Option<(i64, i64)>,
    pub epoch: Option<u64>,
    pub closed: Set<U>,
    pub allowed: Option<Set<L>>,
}

/// The slot and the tag that a summary knows a unit by.
#[verifier::reject_recursive_types(U)]
pub ghost struct Names<U> {
    pub slot: spec_fn(U) -> u64,
    pub tag: spec_fn(U) -> UnitTag,
}

pub open spec fn overlaps(window: (i64, i64), from: int, to: int) -> bool {
    window.0 < window.1 && from < window.1 && window.0 < to
}

/// A row without a label is seen by every reader.
pub open spec fn answers<U, L>(row: Row<U, L>, question: Question<U, L>) -> bool {
    &&& question.window matches Some(window) ==> overlaps(window, row.from, row.to)
    &&& !(question.epoch matches Some(epoch) && row.erased_at matches Some(at) && at <= epoch)
    &&& forall|unit: U| row.units.contains(unit) ==> !#[trigger] question.closed.contains(unit)
    &&& question.allowed matches Some(allowed) ==> (row.label matches Some(label) ==> allowed.contains(label))
}

/// The summary holds of every row.
pub open spec fn describes<U, L>(page: PageFacts, names: Names<U>, rows: Seq<Row<U, L>>) -> bool {
    &&& page.empty ==> rows.len() == 0
    &&& forall|i: int| 0 <= i < rows.len() ==> covers_row(page, names, #[trigger] rows[i])
}

pub open spec fn covers_row<U, L>(page: PageFacts, names: Names<U>, row: Row<U, L>) -> bool {
    &&& page.first <= row.from && row.to <= page.last
    &&& page.erased_before matches Some(before) ==> (row.erased_at matches Some(at) && at <= before)
    &&& page.bound ==> exists|unit: U| #[trigger] row.units.contains(unit)
    &&& page.slots matches Some(slots) ==> forall|unit: U| #[trigger] row.units.contains(unit) ==>
            (names.slot)(unit) != 0 && slots & (names.slot)(unit) == (names.slot)(unit)
    &&& page.common matches Some(tag) ==> exists|unit: U| #[trigger] row.units.contains(unit) && (names.tag)(unit) == tag
    &&& page.labelled ==> row.label is Some
}

/// Every slot of the page is one of a closed unit.
pub open spec fn all_closed(page: PageFacts, asked: Asked) -> bool {
    page.slots matches Some(slots) && asked.closed_slots matches Some(closed) && slots != 0 && slots & !closed == 0
}

pub open spec fn out_of_window(page: PageFacts, asked: Asked) -> bool {
    asked.window matches Some(window) && !overlaps(window, page.first as int, page.last as int)
}

pub open spec fn out_of_epoch(page: PageFacts, asked: Asked) -> bool {
    page.erased_before matches Some(before) && asked.epoch matches Some(epoch) && before <= epoch
}

}

/// Whether to pass over a page. `closes` tells whether a tag is that of a closed unit, and `misses` whether none of the
/// page's labels is one the read may see. Neither is asked where the answer cannot matter.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|tag: &UnitTag| #[trigger] call_requires(closes, (tag,)),
        call_requires(misses, ()),
    ensures
        out is SkipEmpty <==> page.empty,
        out is SkipValidTime <==> !page.empty && out_of_window(*page, *asked),
        out is SkipAllErased ==> !page.empty && (out_of_epoch(*page, *asked) || (page.bound && (all_closed(*page, *asked)
            || (page.common matches Some(tag) && call_ensures(closes, (&tag,), true))))),
        out is SkipLabelClearance ==> !page.empty && page.labelled && call_ensures(misses, (), true),
        out is MayMatch ==> !out_of_epoch(*page, *asked) && !(page.bound && all_closed(*page, *asked)),
))]
pub fn decide<C: Fn(&UnitTag) -> bool, M: Fn() -> bool>(page: &PageFacts, asked: &Asked, closes: C, misses: M) -> ZoneMapDecision {
    if page.empty { return ZoneMapDecision::SkipEmpty; }
    if let Some((from, to)) = asked.window {
        if !(from < to && page.first < to && from < page.last) { return ZoneMapDecision::SkipValidTime; }
    }
    if let (Some(before), Some(epoch)) = (page.erased_before, asked.epoch) {
        if before <= epoch { return ZoneMapDecision::SkipAllErased; }
    }
    if page.bound {
        if let (Some(slots), Some(closed)) = (page.slots, asked.closed_slots) {
            if slots != 0 && slots & !closed == 0 { return ZoneMapDecision::SkipAllErased; }
        }
        if let Some(tag) = page.common {
            if closes(&tag) { return ZoneMapDecision::SkipAllErased; }
        }
    }
    if page.labelled && misses() { return ZoneMapDecision::SkipLabelClearance; }
    ZoneMapDecision::MayMatch
}
