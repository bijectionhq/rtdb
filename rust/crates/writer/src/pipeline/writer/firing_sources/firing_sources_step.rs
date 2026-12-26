//! How a firing counts its sources, and which edits, postings and rows belong to it.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a retained commit still says of the place that a reaction follows.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: keyed_wake
pub(crate) enum Names {
    Place,
    /// An erase took the place from an edit, so the commit could be one of this place.
    Table,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: keyed_wake = RTDB.Writer.KeyedWake.seriesEdit
pub(crate) open spec fn series_edit_spec(prior: Option<Names>, selected: bool, erased: bool) -> Option<Names> {
    if selected { Some(Names::Place) }
    else {
        match prior {
            Some(known) => Some(known),
            None => if erased { Some(Names::Table) } else { None },
        }
    }
}

// lean-link: keyed_wake = RTDB.Writer.KeyedWake.mayCountAsErased
pub(crate) open spec fn may_count_as_erased_spec(names: Names) -> bool {
    match names {
        Names::Table => true,
        Names::Place => false,
    }
}

/// Two edits consume one place of one reaction.
pub(super) open spec fn one_place(reaction: u128, place: Seq<u8>, other: u128, other_place: Seq<u8>) -> bool {
    reaction == other && place == other_place
}
}

/// A selected edit always requires a read, irrespective of how many other edits lost their place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == series_edit_spec(prior, selected, erased)))]
pub(super) fn series_edit(prior: Option<Names>, selected: bool, erased: bool) -> Option<Names> {
    if selected { return Some(Names::Place); }
    match prior {
        Some(_) => prior,
        None if erased => Some(Names::Table),
        None => None,
    }
}

/// When the committed entry is absent, only a table-only match may stand for an erased source.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == may_count_as_erased_spec(names)))]
pub(super) fn may_count_as_erased(names: Names) -> bool {
    matches!(names, Names::Table)
}

/// What an edit is beside those that a Submit already has.
#[derive(Clone, Copy)]
pub(super) enum Repeat {
    New,
    /// The same edit of the place again, in another arm.
    Same,
    /// Another edit of a place that has one.
    Conflict,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> sources > limit))]
pub(super) fn over_limit(sources: usize, limit: usize) -> bool {
    sources > limit
}

/// Whether a cursor lies behind the predecessor of its edit, in history that is not committed yet.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> through <= head))]
pub(super) fn past_head(through: u64, head: u64) -> bool {
    through > head
}

/// Whether the event that a firing checks is owed no more, or never was.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !retired && posted))]
pub(super) fn is_unowed(retired: bool, posted: bool) -> bool {
    retired || !posted
}

/// `equal` says of the edit that already has the place whether it is this one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is New <==> equal is None,
        out is Same <==> equal == Some(true),
        out is Conflict <==> equal == Some(false),
))]
pub(super) fn repeat_of(equal: Option<bool>) -> Repeat {
    match equal {
        None => Repeat::New,
        Some(true) => Repeat::Same,
        Some(false) => Repeat::Conflict,
    }
}

/// Whether two edits consume one place of one reaction.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> one_place(reaction, place@, other, other_place@)))]
pub(super) fn same_place(reaction: u128, place: &[u8], other: u128, other_place: &[u8]) -> bool {
    if reaction != other || place.len() != other_place.len() {
        return false;
    }
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= place@.len(),
            place@.len() == other_place@.len(),
            reaction == other,
            forall|i: int| 0 <= i < next ==> #[trigger] place@[i] == other_place@[i],
        decreases place@.len() - next,
    ))]
    while next < place.len() {
        if place[next] != other_place[next] {
            return false;
        }
        next += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(place@ =~= other_place@); }
    true
}

/// Whether a row address names a change that the writer made in the place of a source.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_table && same_place && by_writer))]
pub(super) fn is_change_of_place(same_table: bool, same_place: bool, by_writer: bool) -> bool {
    same_table && same_place && by_writer
}

/// Whether the authority judges the label of a row. A keyed source has one row, and another source has every row of its table.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> named == Some(false)))]
pub(super) fn is_row_of_source(named: Option<bool>) -> bool {
    match named { Some(named) => named, None => true }
}

/// The transaction of a version, where an event coordinate can hold it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> version <= i64::MAX,
        out is Some ==> out->Some_0 == version,
))]
pub(super) fn transaction_of(version: u64) -> Option<i64> {
    if version <= i64::MAX as u64 { Some(version as i64) } else { None }
}

/// The ordinal of an event in its transaction. A source that is a whole commit has the first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        ordinal is Some ==> out == ordinal->Some_0,
        ordinal is None ==> out == 0,
))]
pub(super) fn event_ordinal(ordinal: Option<u64>) -> u64 {
    match ordinal { Some(ordinal) => ordinal, None => 0 }
}
