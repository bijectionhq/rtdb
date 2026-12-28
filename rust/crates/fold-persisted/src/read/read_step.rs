//! What a read owes the history, the clock and the files of its root before it answers.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The recorded time that a stored frontier holds.
pub open spec fn recorded(system_time: i64) -> Option<i64> {
    if system_time > i64::MIN { Some(system_time) } else { None }
}

/// The time that a frontier stores for a recorded one.
pub open spec fn stored(recorded: Option<i64>) -> i64 {
    match recorded { Some(at) => at, None => i64::MIN }
}

}

/// What remains to check once the history floor admits the read.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum PrefixCheck {
    AtHead,
    CheckUndo,
    RefuseSuffix,
}

/// Only a durable read can select a prefix other than the root of a staged suffix.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is AtHead <==> at_head,
        out is CheckUndo <==> !at_head && !layered,
        out is RefuseSuffix <==> !at_head && layered,
))]
pub(super) fn prefix_check(layered: bool, at_head: bool) -> PrefixCheck {
    if at_head {
        PrefixCheck::AtHead
    } else if layered {
        PrefixCheck::RefuseSuffix
    } else {
        PrefixCheck::CheckUndo
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum RowPrefix<T> {
    Whole,
    Capped { position: u64, time: Option<T> },
}

/// A historical version always bounds the rows, even if its data has no recorded time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Whole <==> selected >= head,
        out matches RowPrefix::Capped { position, time } ==> position == selected && time == recorded,
))]
pub(super) fn row_prefix<T>(selected: u64, head: u64, recorded: Option<T>) -> RowPrefix<T> {
    if selected < head {
        RowPrefix::Capped { position: selected, time: recorded }
    } else {
        RowPrefix::Whole
    }
}

/// A staged read takes declarations and drops from the suffix, even though its durable cut stays at the root.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        staged is None ==> out == selected,
        staged matches Some(top) ==> out == top,
))]
pub(super) fn label_version<T>(selected: T, staged: Option<T>) -> T {
    match staged {
        Some(top) => top,
        None => selected,
    }
}

/// The recorded time that a stored frontier holds. The least time stands for none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == recorded(system_time),
))]
pub(super) fn recorded_time(system_time: i64) -> Option<i64> {
    if system_time == i64::MIN { None } else { Some(system_time) }
}

/// The time that a stored frontier holds for data of this recorded time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == stored(time),
))]
pub(super) fn frontier_time(time: Option<i64>) -> i64 {
    match time {
        Some(at) => at,
        None => i64::MIN,
    }
}

/// Whether nothing was left behind: no table without its files, or no erase in the ledger.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> left == 0,
))]
pub(super) fn none_left(left: usize) -> bool {
    left == 0
}

/// Whether a floor was raised at all. Only then does the metadata of a bare snapshot need a time to judge it by.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> floor != i64::MIN,
))]
pub(super) fn floor_raised(floor: i64) -> bool {
    floor > i64::MIN
}

/// Published statistics cover the entire place, so only a table-wide reader may use them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    all_rows ==> out == candidate,
    !all_rows ==> out is None,
))]
pub(super) fn readable_epochs<T>(all_rows: bool, candidate: Option<T>) -> Option<T> {
    if all_rows { candidate } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> (!inherited || columns == 0),
))]
pub(super) fn inherited_mask_blocks(inherited: bool, columns: usize) -> bool {
    inherited && columns > 0
}

/// A later version breaks a tie in system time. Equality in both coordinates is covered.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> (time < clock || (time == clock && version <= at)),
))]
pub(super) fn erase_after(time: i64, version: u64, clock: i64, at: u64) -> bool {
    time > clock || (time == clock && version > at)
}

/// An unreadable erase ledger cannot certify the published statistics.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> answer == Ok(false),
))]
pub(super) fn ledger_blocks<E>(answer: Result<bool, E>) -> bool {
    match answer {
        Ok(later) => later,
        Err(_) => true,
    }
}
