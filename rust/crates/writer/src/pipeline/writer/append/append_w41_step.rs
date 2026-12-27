//! When a group reads the interests on the rows that it changes.
//!
//! `verification/verus/w41_c06_steps` mounts this file and `rust/crates/writer` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The interests are read once for a burst, and only for a group that can end one.
pub open spec fn opens(application: bool, rows: bool, held: bool) -> bool {
    !held && (application || rows)
}

}

/// Whether a write changes rows that its entry does not show: it masks some, or takes some out of the head.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> no_masked && no_removals))]
pub(super) fn takes_rows(no_masked: bool, no_removals: bool) -> bool {
    !no_masked || !no_removals
}

/// `application`: a write of the group is the application's. `rows`: one takes rows. `held`: the interests are read already.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == opens(application, rows, held)))]
pub(super) fn opens_interests(application: bool, rows: bool, held: bool) -> bool {
    (application || rows) && !held
}
