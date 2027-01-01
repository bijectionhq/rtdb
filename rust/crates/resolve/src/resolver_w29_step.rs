//! The position a batch reserves, the valid time an operation leaves open, and the span above it.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The position behind the last one. The first batch of a log takes position zero, and the last position has none behind it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    predecessor is None ==> out == Some(0i64),
    predecessor matches Some(last) ==> (out is None <==> last == i64::MAX),
    predecessor matches Some(last) ==> (out matches Some(next) ==> next == last + 1),
))]
pub(crate) fn next_position(predecessor: Option<i64>) -> Option<i64> {
    match predecessor {
        None => Some(0),
        Some(last) => if last < i64::MAX { Some(last + 1) } else { None },
    }
}

/// An interval of valid time excludes its end, so one that ends where it starts holds no instant.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(exists|at: i64| from <= at && #[trigger] below(at, to)),
))]
pub(crate) fn holds_no_instant(from: i64, to: i64) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! { if from < to { assert(below(from, to)); } }
    from >= to
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn below(at: i64, end: i64) -> bool { at < end }
}

/// A bound that the operation leaves out: it starts at the transaction and never ends.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == (if from is Some { from->0 } else { transaction }),
    out.1 == (if to is Some { to->0 } else { i64::MAX }),
))]
pub(crate) fn valid_bounds(from: Option<i64>, to: Option<i64>, transaction: i64) -> (i64, i64) {
    let start = match from { Some(at) => at, None => transaction };
    let end = match to { Some(at) => at, None => i64::MAX };
    (start, end)
}

/// Work under an operation without a span of its own belongs to the span around it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if own is Some { own } else { around },
))]
pub(crate) fn nearest_span<T>(own: Option<T>, around: Option<T>) -> Option<T> {
    match own {
        Some(span) => Some(span),
        None => around,
    }
}

/// The row operation selects the same verb for column validation and execution.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !(insert && patch),
    ensures
        insert ==> out == on_insert,
        patch ==> out == on_patch,
        !insert && !patch ==> out == on_put,
))]
pub(crate) fn row_verb<T>(insert: bool, patch: bool, on_insert: T, on_patch: T, on_put: T) -> T {
    if insert { on_insert } else if patch { on_patch } else { on_put }
}
