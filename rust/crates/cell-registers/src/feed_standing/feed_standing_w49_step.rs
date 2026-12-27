//! Which head read failures mean the pool has no change to report.

#![forbid(unsafe_code)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn no_head(not_found: bool, retired_unborn: bool) -> bool { not_found || retired_unborn }

}

/// A retired reservation is an ended head, distinct from a missing register.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !(not_found && retired_unborn),
    ensures out == no_head(not_found, retired_unborn),
))]
pub(super) fn absent(not_found: bool, retired_unborn: bool) -> bool {
    not_found || retired_unborn
}
