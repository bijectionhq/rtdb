//! What arguments and statements take of a memory budget, and how a list of argument chunks grows.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// `out` is `total`, or nothing where no word holds it.
pub(crate) open spec fn counted(out: Option<usize>, total: int) -> bool {
    match out {
        Some(bytes) => bytes as int == total,
        None => total > usize::MAX as int,
    }
}

/// A text of `capacity` bytes and what holds it.
pub(crate) open spec fn text(capacity: usize) -> int { capacity + 64 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures counted(out, bytes + more)))]
pub(super) fn grown(bytes: usize, more: usize) -> Option<usize> {
    bytes.checked_add(more)
}

/// The bytes of `count` slots of `each` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures counted(out, count as int * each as int)))]
pub(super) fn slots(count: usize, each: usize) -> Option<usize> {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(0 <= count as int * each as int) by (nonlinear_arith) requires count >= 0, each >= 0;
    }
    count.checked_mul(each)
}

/// `bytes`, and `count` slots of `each` bytes behind them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures counted(out, bytes + count as int * each as int)))]
pub(super) fn slots_beyond(bytes: usize, count: usize, each: usize) -> Option<usize> {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(0 <= count as int * each as int) by (nonlinear_arith) requires count >= 0, each >= 0;
    }
    match count.checked_mul(each) {
        Some(more) => bytes.checked_add(more),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures counted(out, bytes + text(capacity))))]
pub(super) fn text_bytes(bytes: usize, capacity: usize) -> Option<usize> {
    match bytes.checked_add(capacity) {
        Some(held) => held.checked_add(64),
        None => None,
    }
}

/// `bytes`, and the two names of a table behind them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures counted(out, bytes + text(schema) + text(table))))]
pub(super) fn table_bytes(bytes: usize, schema: usize, table: usize) -> Option<usize> {
    match text_bytes(bytes, schema) {
        Some(held) => text_bytes(held, table),
        None => None,
    }
}

/// Whether two lists of columns are equally long, so that each has its counterpart.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> left == right))]
pub(super) fn same_width(left: usize, right: usize) -> bool {
    left == right
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> rows == 1))]
pub(super) fn one_row(rows: usize) -> bool {
    rows == 1
}

/// The capacity that a list has once it holds `needed` entries. It never gives room back.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out >= needed, out >= capacity,
    out == needed || out == capacity,
))]
pub(super) fn capacity_after(needed: usize, capacity: usize) -> usize {
    if needed > capacity { needed } else { capacity }
}

/// How many entries a list of `held` has to make room for, if it cannot hold `needed` yet.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires held <= needed,
    ensures
        out is Some <==> capacity < needed,
        out matches Some(more) ==> held + more == needed,
))]
pub(super) fn shortfall(capacity: usize, held: usize, needed: usize) -> Option<usize> {
    if capacity < needed { Some(needed - held) } else { None }
}
