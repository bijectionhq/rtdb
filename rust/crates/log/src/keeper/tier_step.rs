//! Keeper placement and pipeline limits.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn depth(configured: Option<usize>, inherited: usize) -> usize {
    match configured { None => inherited, Some(n) => n }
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
