//! Grouped count admission, history alignment and declaration changes.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn active(current: Option<u64>, epoch: u64) -> bool { current == Some(epoch) }

pub open spec fn rebuild(count: usize, dropped: bool) -> bool { count > 0 && !dropped }

pub open spec fn same_indexes(dropped: bool, ordered: bool, ranked: bool) -> bool {
    !dropped && ordered && ranked
}
}

/// An increase needs a known count before the declared limit can be checked.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Capacity {
    Unknown,
    Exceeded,
    Fits,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        raised ==> call_requires(unplaced, ()),
        call_requires(count, ()),
    ensures
        out matches Err(error) ==> raised && call_ensures(unplaced, (), Err::<bool, E>(error)),
        out matches Ok(Capacity::Unknown) ==> raised && call_ensures(unplaced, (), Ok::<bool, E>(true)),
        out matches Ok(Capacity::Exceeded) ==> ((!raised || call_ensures(unplaced, (), Ok::<bool, E>(false)))
            && (exists|n: u64| #[trigger] call_ensures(count, (), n) && n > limit)),
        out matches Ok(Capacity::Fits) ==> ((!raised || call_ensures(unplaced, (), Ok::<bool, E>(false)))
            && (exists|n: u64| #[trigger] call_ensures(count, (), n) && n <= limit)),
))]
pub(crate) fn capacity<E, U: FnOnce() -> Result<bool, E>, C: FnOnce() -> u64>(
    raised: bool, unplaced: U, count: C, limit: u64,
) -> Result<Capacity, E> {
    if raised {
        match unplaced() {
            Err(error) => return Err(error),
            Ok(true) => return Ok(Capacity::Unknown),
            Ok(false) => {}
        }
    }
    if count() > limit { Ok(Capacity::Exceeded) } else { Ok(Capacity::Fits) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (constraints matches Some(n) && n > 0),
))]
pub(crate) fn tallied(constraints: Option<usize>) -> bool {
    match constraints { Some(n) => n != 0, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (tallied && !saved),
))]
pub(crate) fn remember(tallied: bool, saved: bool) -> bool {
    tallied && !saved
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if prior <= versions { versions - prior } else { 0 },
))]
pub(crate) fn own_prefix(versions: usize, prior: usize) -> usize {
    if prior <= versions { versions - prior } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (missing_basis || current),
))]
pub(crate) fn keep_version(missing_basis: bool, current: bool) -> bool {
    missing_basis || current
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (delta != 0),
))]
pub(crate) fn moves_count(delta: i64) -> bool {
    delta != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == rebuild(count, dropped),
))]
pub(crate) fn count_declared(count: usize, dropped: bool) -> bool {
    count != 0 && !dropped
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == active(current, epoch),
))]
pub(crate) fn current_epoch(current: Option<u64>, epoch: u64) -> bool {
    match current { Some(v) => v == epoch, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == same_indexes(dropped, ordered, ranked),
))]
pub(crate) fn indexes_unchanged(dropped: bool, ordered: bool, ranked: bool) -> bool {
    ordered && ranked && !dropped
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (now < last),
))]
pub(crate) fn has_future(now: i64, last: i64) -> bool {
    now < last
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= held && out <= valid && (out == held || out == valid),
))]
pub(crate) fn earliest(held: i64, valid: i64) -> i64 {
    if held < valid { held } else { valid }
}
