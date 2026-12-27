//! Wire intervals and the lifecycle of pending append evidence.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn marked(marks: Seq<u64>, at: u64) -> bool {
    exists|i: int| 0 <= i < marks.len() && (#[trigger] marks[i]) == at
}

pub open spec fn survives(mark: u64, head: u64) -> bool { mark <= head }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match upper { Some(hi) => Some((lower, hi)), None => None },
))]
pub(super) const fn wire_bounds(lower: i64, upper: Option<i64>) -> Option<(i64, i64)> {
    match upper {
        Some(hi) => Some((lower, hi)),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (upper >= lower),
))]
pub(super) fn persisted_interval(lower: i64, upper: i64) -> bool {
    upper >= lower
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (stored == chosen),
))]
pub(super) fn reuse_fact(stored: i64, chosen: i64) -> bool {
    stored == chosen
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!marked(marks@, at)),
))]
pub(super) fn new_mark(marks: &[u64], at: u64) -> bool {
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= marks@.len(),
            forall|j: int| 0 <= j < i ==> (#[trigger] marks@[j]) != at,
        decreases marks@.len() - i,
    ))]
    while i < marks.len() {
        if marks[i] == at { return false; }
        i += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (mark != withdrawn),
))]
pub(super) fn keep_after_uncarry(mark: u64, withdrawn: u64) -> bool {
    mark != withdrawn
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (survives(mark, head)),
))]
pub(super) fn keep_at_head(mark: u64, head: u64) -> bool {
    mark <= head
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!covered),
))]
pub(super) fn pending_after_commit(covered: bool) -> bool {
    !covered
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!confirmed),
))]
pub(super) fn pending_after_recovery(confirmed: bool) -> bool {
    !confirmed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count != 0),
))]
pub(super) fn has_pending(count: usize) -> bool {
    count != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (throughs > 0),
))]
pub(super) fn has_carry_targets(throughs: usize) -> bool {
    throughs > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if valid { bounds } else { default }),
))]
pub(super) fn clock_floor<T>(valid: bool, bounds: T, default: T) -> T {
    if valid { bounds } else { default }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match authenticated { Some(at) => at, None => i64::MIN },
))]
pub(super) fn lower_or_min(authenticated: Option<i64>) -> i64 {
    match authenticated { Some(at) => at, None => i64::MIN }
}
