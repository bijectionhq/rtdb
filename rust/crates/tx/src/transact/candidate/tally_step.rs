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

// lean-link: predecessor_step = RTDB.Transaction.Predecessor.rebuildGroups
pub open spec fn count_declared_spec(count: usize, dropped: bool) -> bool { count > 0 && !dropped }

// lean-link: predecessor_step = RTDB.Transaction.Predecessor.reuseIndexes
pub open spec fn indexes_unchanged_spec(dropped: bool, ordered: bool, ranked: bool) -> bool {
    !dropped && ordered && ranked
}
}

/// Only a change to an included live table can require scanning its history.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum IndexAction {
    Ignore,
    Clear,
    Measure,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires (included && !dropped) ==> call_requires(unchanged, ()),
    ensures
        (out is Ignore) <==> !included,
        out is Clear ==> included && (dropped || call_ensures(unchanged, (), true)),
        out is Measure ==> included && !dropped && call_ensures(unchanged, (), false),
))]
pub(crate) fn index_action<U: FnOnce() -> bool>(included: bool, dropped: bool, unchanged: U) -> IndexAction {
    if !included { return IndexAction::Ignore; }
    if dropped { return IndexAction::Clear; }
    if unchanged() { IndexAction::Clear } else { IndexAction::Measure }
}

/// A single version with unread columns selects the tolerant history read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|i: int| 0 <= i < versions@.len() ==> #[trigger] call_requires(missing, (&versions@[i],)),
    ensures
        out ==> exists|i: int| 0 <= i < versions@.len() && #[trigger] call_ensures(missing, (&versions@[i],), true),
        !out ==> forall|i: int| 0 <= i < versions@.len() ==> #[trigger] call_ensures(missing, (&versions@[i],), false),
))]
pub(crate) fn needs_tolerant<T, F: Fn(&T) -> bool>(versions: &[T], missing: F) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= versions@.len(),
            forall|i: int| 0 <= i < versions@.len() ==> #[trigger] call_requires(missing, (&versions@[i],)),
            forall|i: int| 0 <= i < at ==> #[trigger] call_ensures(missing, (&versions@[i],), false),
        decreases versions@.len() - at,
    ))]
    while at < versions.len() {
        if missing(&versions[at]) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(call_ensures(missing, (&versions@[at as int],), true)); }
            return true;
        }
        at += 1;
    }
    false
}

/// Unchanged unread history needs no new debt. A failed increment must abort the fold.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires changed ==> call_requires(increment, ()),
    ensures
        (out == Ok::<Option<T>, E>(None)) <==> !changed,
        out matches Ok(Some(debt)) ==> changed && call_ensures(increment, (), Ok::<T, E>(debt)),
        out matches Err(reason) ==> changed && call_ensures(increment, (), Err::<T, E>(reason)),
))]
pub(crate) fn unplaced_debt<T, E, F: FnOnce() -> Result<T, E>>(
    changed: bool, increment: F,
) -> Result<Option<T>, E> {
    if !changed { return Ok(None); }
    match increment() {
        Ok(debt) => Ok(Some(debt)),
        Err(reason) => Err(reason),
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
    ensures out == count_declared_spec(count, dropped),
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
    ensures out == indexes_unchanged_spec(dropped, ordered, ranked),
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
        out.1 == (check matches Some(Ok(()))),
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
