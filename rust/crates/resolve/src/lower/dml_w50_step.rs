//! Only updates carry a source IID through the put projection.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn projected<T>(update: bool, source: Option<T>) -> Option<T> {
    if !update { None } else { source }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == projected(update, source),
))]
pub(super) fn read_iid<T>(update: bool, source: Option<T>) -> Option<T> {
    if update { source } else { None }
}
