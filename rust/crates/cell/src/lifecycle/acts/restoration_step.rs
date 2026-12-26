//! Restore order admission, receipt replay and refusal persistence.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn distinct(database: u128, child: Option<u128>) -> bool {
    child != Some(database)
}

pub open spec fn order_flags(database: u128, child: Option<u128>, dependency: Option<u64>) -> Option<(bool, bool)> {
    if distinct(database, child) { Some((dependency is Some, child is Some)) } else { None }
}

pub open spec fn fill(recorded: bool, requested: bool) -> bool { !recorded && requested }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (distinct(database, child)),
))]
pub(crate) fn distinct_child(database: u128, child: Option<u128>) -> bool {
    match child { Some(id) => id != database, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (child is Some),
))]
pub(crate) fn keeps_copy(child: Option<u128>) -> bool {
    child.is_some()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (dependency is Some),
))]
pub(crate) fn records_custody(dependency: Option<u64>) -> bool {
    dependency.is_some()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == order_flags(database, child, dependency),
))]
pub(crate) fn admit_order(database: u128, child: Option<u128>, dependency: Option<u64>) -> Option<(bool, bool)> {
    if !distinct_child(database, child) { return None; }
    Some((records_custody(dependency), keeps_copy(child)))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (fill(recorded, requested)),
))]
pub(crate) fn fill_copy(recorded: bool, requested: bool) -> bool {
    requested && !recorded
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!claimed_id),
))]
pub(crate) fn preserve_error(claimed_id: bool) -> bool {
    !claimed_id
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (busy == Some(true)),
))]
pub(crate) fn settle_hidden(busy: Option<bool>) -> bool {
    match busy { Some(pending) => pending, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (written == Some(true)),
))]
pub(crate) fn refusal_recorded(written: Option<bool>) -> bool {
    match written { Some(done) => done, None => false }
}
