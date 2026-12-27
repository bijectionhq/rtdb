//! Which erases a page of the change feed reads and reports, and when its floor is known without a read.
//!
//! `verification/verus/w33_c05_steps` mounts this file and `rust/crates/database` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Whether an owner holds a row. An owner of the whole table holds each one.
pub open spec fn owned(held: Option<bool>) -> bool {
    match held { Some(held) => held, None => true }
}

}

/// Whether the version of the feed's floor is known as it is: no time bounds the feed, or a raised floor reaches the bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> unbounded || (raised matches Some(at) && at >= floor),
))]
pub(super) fn floor_is_known(unbounded: bool, raised: Option<i64>, floor: i64) -> bool {
    match raised {
        Some(at) => unbounded || at >= floor,
        None => unbounded,
    }
}

/// Whether the row of an erase at `at` is read: the erase came after `since`, and the owner holds the row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> at > since && owned(held)))]
pub(super) fn reads_erased_row(at: u64, since: u64, held: Option<bool>) -> bool {
    match held {
        Some(held) => held && at > since,
        None => at > since,
    }
}

/// The erase that a page through `through` can name as the latest of a row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> at <= through, out matches Some(found) ==> found == at,
))]
pub(super) fn reached(at: u64, through: u64) -> Option<u64> {
    if at <= through { Some(at) } else { None }
}

/// Whether an erased range passes the cells of its owner, which then cannot put the rest of the range again. `ends` says of the first
/// and the last id of the range whether the owner holds them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> erased && (ends matches Some(held) && !(held.0 && held.1)),
))]
pub(super) fn passes_owner(ends: Option<(bool, bool)>, erased: bool) -> bool {
    match ends {
        Some((first, last)) => erased && (!first || !last),
        None => false,
    }
}
