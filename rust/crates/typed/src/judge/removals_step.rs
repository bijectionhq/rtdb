//! Deadline visibility and the cursor of a commit-time expiry sweep.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn visible(table_gone: bool, row_gone: bool) -> bool {
    !table_gone && !row_gone
}

pub open spec fn due_at(end: i64, now: i64) -> bool {
    now >= end
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == !visible(table_gone, row_gone),
))]
pub(super) fn row_hidden(table_gone: bool, row_gone: bool) -> bool {
    table_gone || row_gone
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if visible(table_gone, row_gone) { row } else { nothing },
))]
pub(super) fn row_lookup<T>(table_gone: bool, row_gone: bool, row: T, nothing: T) -> T {
    if row_hidden(table_gone, row_gone) { nothing } else { row }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == due_at(deadline, now),
))]
pub(super) fn due(deadline: i64, now: i64) -> bool {
    deadline <= now
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if deadlines@.len() == 1 { Some(deadlines@[0]) } else { None },
))]
pub(super) fn single_deadline(deadlines: &[i64]) -> Option<i64> {
    if deadlines.len() == 1 { Some(deadlines[0]) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if count == 0 { Some(true) } else { None },
))]
pub(super) fn empty_sweep(count: usize) -> Option<bool> {
    if count == 0 { Some(true) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None <==> deadlines@.len() > 1,
        out matches Some(answer) ==> (answer <==>
            forall|i: int| 0 <= i < deadlines@.len() ==> #[trigger] deadlines@[i] <= now),
))]
pub(super) fn short_sweep(deadlines: &[i64], now: i64) -> Option<bool> {
    match single_deadline(deadlines) {
        Some(end) => Some(due(end, now)),
        None => empty_sweep(deadlines.len()),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> next < count,
))]
pub(super) fn pending(next: usize, count: usize) -> bool {
    next < count
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires next < _count,
    ensures out == next + 1, out <= _count,
))]
pub(super) fn advance(next: usize, _count: usize) -> usize {
    next + 1
}
