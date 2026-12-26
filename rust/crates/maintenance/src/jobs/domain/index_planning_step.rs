//! Stage retirement decisions and bounded cold section planning.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn settled(applied: bool, already: bool) -> bool {
    applied || already
}

pub open spec fn retry(result: Option<bool>) -> bool {
    result == Some(false)
}

pub open spec fn pass_size(manifests: usize) -> usize {
    if manifests <= 4 { manifests } else { 4 }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> settled(applied, already),
))]
pub(crate) fn retirement_settled(applied: bool, already: bool) -> bool {
    already || applied
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> retry(result),
))]
pub(crate) fn retry_retirement(result: Option<bool>) -> bool {
    matches!(result, Some(false))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !has_index,
))]
pub(crate) fn skip_discovery(has_index: bool) -> bool {
    !has_index
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if detached { Some(name) } else { None },
))]
pub(crate) fn retire_name<T>(detached: bool, name: T) -> Option<T> {
    if detached { Some(name) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> names > 0,
))]
pub(crate) fn publish_retirement(names: usize) -> bool {
    names != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match last { Some(version) => version, None => 0 },
))]
pub(crate) fn erase_floor(last: Option<u64>) -> u64 {
    match last { None => 0, Some(version) => version }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == 4,
))]
pub(crate) fn cold_budget() -> usize {
    4
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == pass_size(manifests), out <= manifests, out <= 4,
))]
pub(crate) fn cold_limit(manifests: usize) -> usize {
    if manifests < cold_budget() { manifests } else { cold_budget() }
}
