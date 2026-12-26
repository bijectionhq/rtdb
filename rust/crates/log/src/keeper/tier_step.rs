//! Keeper placement, pipeline limits and the budget for a held read.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn depth(configured: Option<usize>, inherited: usize) -> usize {
    match configured { None => inherited, Some(n) => n }
}

pub open spec fn fits(call: int, hold: int, deadline: int) -> bool {
    call + hold <= deadline
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == depth(configured, inherited),
))]
pub(crate) fn pipeline_depth(configured: Option<usize>, inherited: usize) -> usize {
    match configured { Some(n) => n, None => inherited }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count > 0),
))]
pub(crate) fn has_zones(count: usize) -> bool {
    count != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == count * 1048576,
))]
pub(crate) const fn mebibytes(count: u32) -> u64 {
    (count as u64) * 1048576
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == task_mib * 65536,
))]
pub(crate) const fn append_budget(task_mib: u32) -> u64 {
    mebibytes(task_mib) / 16
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == first + second,
))]
pub(crate) const fn store_seconds(first: u32, second: u32) -> u64 {
    first as u64 + second as u64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fits(call as int, hold as int, deadline as int),
))]
pub(crate) const fn transport_covers(call: u128, hold: u128, deadline: u128) -> bool {
    call <= deadline && hold <= deadline - call
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == (match placement { Some(members) => members@, None => Seq::empty() }),
))]
pub(crate) fn initial_members<T>(placement: Option<Vec<T>>) -> Vec<T> {
    match placement { Some(members) => members, None => Vec::new() }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match directory { Some(source) => Ok(source), None => Err(()) }),
))]
pub(crate) fn refresh_source<T>(directory: Option<T>) -> Result<T, ()> {
    match directory { None => Err(()), Some(source) => Ok(source) }
}
