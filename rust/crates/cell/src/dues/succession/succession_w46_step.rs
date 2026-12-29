//! A newborn takes one row wake and the inherited stages in catalog order.
//! Neither a birth nor a handover submits an empty batch.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn has_work(count: nat) -> bool {
    count > 0
}

pub(super) open spec fn newborn_timers(first: bool, indexes: bool, expiring: bool, count: nat) -> (bool, bool) {
    (first && expiring, indexes && has_work(count))
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> has_work(items@.len()),
    out matches Some(batch) ==> batch@ == items@,
))]
pub(super) fn pending<T>(items: &[T]) -> Option<&[T]> {
    if items.is_empty() { None } else { Some(items) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out.0, out.1 is Some) == newborn_timers(first, indexes, expiring, stages@.len()),
    out.1 matches Some(batch) ==> batch@ == stages@,
))]
pub(super) fn at_birth<T>(first: bool, indexes: bool, expiring: bool, stages: &[T]) -> (bool, Option<&[T]>) {
    let inherited = if indexes { pending(stages) } else { None };
    (first && expiring, inherited)
}
