//! The end of work that rests on several admissions: the earliest of their ends.
//!
//! The Verus area is `typed_steps`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The earliest of `first` and `ends`, or `None` where it is not after `lower`. No admission ends before the work does.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(until) ==> {
            &&& lower < until <= first
            &&& forall|i: int| 0 <= i < ends@.len() ==> until <= #[trigger] ends@[i]
            &&& until == first || exists|i: int| 0 <= i < ends@.len() && until == #[trigger] ends@[i]
        },
        out is None <==> first <= lower || exists|i: int| 0 <= i < ends@.len() && #[trigger] ends@[i] <= lower,
))]
pub(super) fn earliest_end(first: i64, ends: &[i64], lower: i64) -> Option<i64> {
    let (mut until, mut at): (i64, usize) = (first, 0);
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= ends@.len(),
            until <= first,
            forall|i: int| 0 <= i < at ==> until <= #[trigger] ends@[i],
            until == first || exists|i: int| 0 <= i < at && until == #[trigger] ends@[i],
        decreases ends@.len() - at,
    ))]
    while at < ends.len() {
        if ends[at] < until { until = ends[at]; }
        at += 1;
    }
    if until > lower { Some(until) } else { None }
}
