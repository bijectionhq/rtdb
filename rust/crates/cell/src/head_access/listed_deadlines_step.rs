//! Read budgets, eligibility and observation times for a listed deadline page.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn can_read(left: usize) -> bool { left > 0 }

pub open spec fn seen(fired: Option<i64>) -> i64 {
    match fired { Some(time) => time, None => i64::MIN }
}

pub open spec fn followed(known: Option<bool>) -> bool { known == Some(true) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> beyond == 0,
))]
pub(crate) fn within_limit(beyond: usize) -> bool {
    beyond == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> can_read(silent),
))]
pub(crate) fn read_database(silent: usize) -> bool {
    silent != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if can_read(silent) { Some(attempts) } else { None },
))]
pub(crate) fn read_budget(silent: usize, attempts: u32) -> Option<u32> {
    if read_database(silent) { Some(attempts) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !same,
))]
pub(crate) fn wrong_pool(same: bool) -> bool {
    !same
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !unresolved,
))]
pub(crate) fn propagate_lineage(unresolved: bool) -> bool {
    !unresolved
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (standing == Ok(true) || standing == Err(true)),
))]
pub(crate) fn skip_fork(standing: Result<bool, bool>) -> bool {
    match standing {
        Ok(quarantined) => quarantined,
        Err(invalid) => invalid,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> followed(known),
))]
pub(crate) fn already_followed(known: Option<bool>) -> bool {
    match known {
        None => false,
        Some(active) => active,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == seen(fired),
))]
pub(crate) fn seen_at(fired: Option<i64>) -> i64 {
    match fired {
        Some(time) => time,
        None => i64::MIN,
    }
}
