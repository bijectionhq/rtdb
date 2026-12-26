//! Pure decisions of the embedded engine: what an erase leaves visible, what a fork and a restore keep, and which versions a
//! read or a feed takes.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What one version says of the images that an erase takes.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum TakenImage {
    /// The erase does not take the version.
    Kept,
    /// The erase takes it, and it has the value.
    Same,
    /// The erase takes it, and it has another value.
    Other,
}

/// What a version was to the change that ended it.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum PriorSight {
    Readable,
    Masked,
    Gone,
}

/// What the statistics of a table do with a new version of a row.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum CountAction {
    /// The table keeps no statistics, or dropped them.
    Skip,
    DropAll,
    /// The version takes the place of the slices that it replaces.
    Replace,
}

/// The samples that an edit of a series covered: whether one still stands, and whether an erase reached one.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Covered {
    pub(crate) stands: bool,
    pub(crate) reached: bool,
}

#[cfg(verus_keep_ghost)]
verus! {
/// The end of a slice of valid time. An open one lasts to the greatest instant.
pub(crate) open spec fn slice_end(to: Option<i64>) -> i64 {
    match to {
        Some(at) => at,
        None => i64::MAX,
    }
}

/// Whether an instant lies in a slice of valid time.
pub(crate) open spec fn within(from: i64, to: Option<i64>, at: i64) -> bool { from <= at < slice_end(to) }

/// The incarnation after `held`. The last one is kept.
pub(crate) open spec fn following(held: u64) -> u64 { if held < u64::MAX { (held + 1) as u64 } else { held } }

/// What is known of the covered samples once one more of them is seen.
pub(crate) open spec fn sees(covered: Covered, erased: bool) -> Covered {
    Covered { stands: covered.stands || !erased, reached: covered.reached || erased }
}
}

/// Whether a slice of valid time holds an instant.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> from < slice_end(to),
        out <==> exists|at: i64| #[trigger] within(from, to, at),
))]
pub(super) fn slice_nonempty(from: i64, to: Option<i64>) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! { if from < slice_end(to) { assert(within(from, to, from)); } }
    match to {
        Some(at) => from < at,
        None => from < i64::MAX,
    }
}

/// Whether the slices under an edit need the whole history: the edit is over all time, or starts where no window can.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (always || from == i64::MAX),
))]
pub(super) fn reads_whole_history(always: bool, from: i64) -> bool {
    always || from == i64::MAX
}

/// Whether an erase was told before a reader who held nothing opened its feed at `opened`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (opened matches Some(head) && at <= head),
))]
pub(super) fn told_before_opening(at: u64, opened: Option<u64>) -> bool {
    match opened {
        Some(head) => at <= head,
        None => false,
    }
}

/// Whether an instant stands no later than the end of a walk. A walk without an end takes every one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (until matches Some(end) ==> at <= end),
))]
pub(super) fn within_walk(at: i64, until: Option<i64>) -> bool {
    match until {
        Some(end) => at <= end,
        None => true,
    }
}

/// The incarnation of a restored database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == following(held), held < u64::MAX ==> out > held,
))]
pub(super) fn next_incarnation(held: u64) -> u64 {
    if held < u64::MAX { held + 1 } else { held }
}

/// The oldest version that a lane still has to read from, where the retained history no longer holds what follows it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (after matches Some(at) && at < floor),
        out matches Some(at) ==> after == Some(at),
))]
pub(super) fn lost_reaction(after: Option<u64>, floor: u64) -> Option<u64> {
    match after {
        Some(at) => if at < floor { Some(at) } else { None },
        None => None,
    }
}

/// Whether a child keeps the recorded answers of its parent. A filtered branch can lack the rows that an answer tells of.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(branches && filtered),
))]
pub(super) fn keeps_receipts(branches: bool, filtered: bool) -> bool {
    !branches || !filtered
}

/// Whether a version of a row can carry a closed unit, so that each has to be asked. Without a closure, or without a row under
/// any unit, none can.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (closures && units),
))]
pub(super) fn asks_versions(closures: bool, units: bool) -> bool {
    closures && units
}

/// What the statistics do with a new version. An erase that reached the row leaves no image to take out, so they drop all.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Skip <==> !counted,
        out is DropAll <==> (counted && erased),
        out is Replace <==> (counted && !erased),
))]
pub(super) fn count_action(counted: bool, erased: bool) -> CountAction {
    if !counted {
        CountAction::Skip
    } else if erased {
        CountAction::DropAll
    } else {
        CountAction::Replace
    }
}

/// Whether the end of a row by time can change an answer: it is the end that the walk stands at, and the read could take the row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (ends_here && in_place && in_time && admitted),
))]
pub(super) fn can_end_answer(ends_here: bool, in_place: bool, in_time: bool, admitted: bool) -> bool {
    ends_here && in_place && in_time && admitted
}

/// Whether a removal is masked: it was before, or a closed unit is among those it carries.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(!masked && disjoint),
))]
pub(super) fn masks_removal(masked: bool, disjoint: bool) -> bool {
    masked || !disjoint
}

/// What is known of the samples that an edit covered, once one more of them is seen.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == sees(covered, erased),
))]
pub(super) fn cover(covered: Covered, erased: bool) -> Covered {
    if erased {
        Covered { stands: covered.stands, reached: true }
    } else {
        Covered { stands: true, reached: covered.reached }
    }
}

/// Whether a put of the same commit went before an edit that covers it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (put < edit && covers),
))]
pub(super) fn put_under(put: u64, edit: u64, covers: bool) -> bool {
    put < edit && covers
}

/// Whether the page before told the event at `index` of the commit `at` already. It ended after `skip` events of `resumed`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (resumed == Some(at) && index < skip),
))]
pub(super) fn told_already(resumed: Option<u64>, at: u64, index: usize, skip: usize) -> bool {
    match resumed {
        Some(first) => first == at && index < skip,
        None => false,
    }
}

/// Whether the marker of an erase is told outside the lanes that a feed of a column follows. A marker without the column is in
/// none of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (marker && followed != Some(true)),
))]
pub(super) fn marker_elsewhere(marker: bool, followed: Option<bool>) -> bool {
    match followed {
        Some(inside) => marker && !inside,
        None => marker,
    }
}

/// What a version says of the images that an erase takes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Kept <==> !taken,
        out is Same <==> (taken && same),
        out is Other <==> (taken && !same),
))]
pub(super) fn taken_image(taken: bool, same: bool) -> TakenImage {
    if !taken {
        TakenImage::Kept
    } else if same {
        TakenImage::Same
    } else {
        TakenImage::Other
    }
}

/// What a version was to the change that ended it. A put whose image was purged is masked, as is one under a closed unit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Readable <==> (put && !erased),
        out is Gone <==> (!put && deleted),
        out is Masked <==> ((put && erased) || (!put && !deleted)),
))]
pub(super) fn prior_sight(put: bool, erased: bool, deleted: bool) -> PriorSight {
    if put {
        if erased { PriorSight::Masked } else { PriorSight::Readable }
    } else if deleted {
        PriorSight::Gone
    } else {
        PriorSight::Masked
    }
}
