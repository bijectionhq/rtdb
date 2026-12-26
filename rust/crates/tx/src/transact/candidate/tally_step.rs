//! Grouped count admission, history alignment and declaration changes.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: predecessor_step = RTDB.Transaction.Predecessor.groupActive
pub open spec fn active(current: Option<u64>, epoch: u64) -> bool { current == Some(epoch) }

// lean-link: predecessor_step = RTDB.Transaction.Predecessor.countedGroup
pub open spec fn counted_spec(unplaced: bool, current: Option<u64>, epoch: u64) -> bool {
    !unplaced && current == Some(epoch)
}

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

/// An unplaced row is evidence for admission, never an ordinary group to check.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == counted_spec(unplaced, current, epoch),
))]
pub(crate) fn counted(unplaced: bool, current: Option<u64>, epoch: u64) -> bool {
    !unplaced && current_epoch(current, epoch)
}

/// The unplaced read on an increase precedes resolving the saved group read.
/// The flag records the completed unplaced lookup even if the group itself could not be read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.1 == (check == Some(Ok::<(), E>(()))),
        check matches Some(Err(error)) ==> out.0 == Err::<T, E>(error),
        (check is None || out.1) ==> out.0 == held,
))]
pub(crate) fn prepare_merge<T, E>(held: Result<T, E>, check: Option<Result<(), E>>) -> (Result<T, E>, bool) {
    match check {
        Some(Err(error)) => (Err(error), false),
        Some(Ok(())) => (held, true),
        None => (held, false),
    }
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Counting {
    Fixed(i64),
    Sweep,
    Empty,
}

/// A fixed-time constraint remains decidable even when no future interval can be formed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        fixed matches Some(at) ==> out == Counting::Fixed(at),
        (out is Sweep) <==> (fixed is None && now < last),
        (out is Empty) <==> (fixed is None && now >= last),
))]
pub(crate) fn counting(fixed: Option<i64>, now: i64, last: i64) -> Counting {
    match fixed {
        Some(at) => Counting::Fixed(at),
        None => if has_future(now, last) { Counting::Sweep } else { Counting::Empty },
    }
}
