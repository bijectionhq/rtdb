//! Which archived runs a read may leave unopened.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// One rectangle of a stored version: it holds until `valid_to`, and a newer version closed it at `closed`.
pub struct Standing {
    pub from: i64,
    pub valid_to: i64,
    pub closed: i64,
}

/// The version is the one an instant shows at a cut. A fork's cap hides a version that closed it after the cap.
pub open spec fn stands(version: Standing, at: i64, cut: i64, cap: Option<i64>) -> bool {
    &&& version.from <= cut
    &&& at < version.valid_to
    &&& cut < version.closed || (cap matches Some(cap) && cap < version.closed)
}

/// The bounds a run records hold for each rectangle of each of its versions.
pub open spec fn recorded(version: Standing, least_from: i64, recency: i64) -> bool {
    &&& least_from <= version.from
    &&& (if version.valid_to < version.closed { version.valid_to } else { version.closed }) <= recency
}

}

/// Whether a run may hold a version that some instant from `from` on shows at some cut in `[from, to]`.
/// `least_from` is the least system time its versions start at, and `recency` the last instant at which one can stand.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !out ==> forall|version: Standing, at: i64, cut: i64|
            recorded(version, least_from, recency) && from <= at && from <= cut <= to
                ==> !#[trigger] stands(version, at, cut, cap),
))]
pub fn may_stand(least_from: i64, recency: i64, from: i64, to: i64, cap: Option<i64>) -> bool {
    let floor = match cap {
        Some(cap) => if cap < from { cap } else { from },
        None => from,
    };
    from <= to && least_from <= to && floor <= recency
}

/// Whether no version of a run ended before `floor`, where the first one starts at `least_from`: what starts at the floor or
/// after it ends no earlier. A raise of the history floor owes such a run nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (floor <= least_from),
        out ==> forall|version: Standing, recency: i64|
            #[trigger] recorded(version, least_from, recency) && version.from <= version.closed ==> floor <= version.closed,
))]
pub fn holds_none_below(least_from: i64, floor: i64) -> bool {
    floor <= least_from
}
