//! Whether an erase was carried out in time.
//!
//! `verification/verus/w40_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// An erase at its deadline is still in time.
pub(super) open spec fn late(purged_at: i64, erase_by: i64) -> bool { purged_at > erase_by }

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> late(purged_at, erase_by)))]
pub(super) fn is_late(purged_at: i64, erase_by: i64) -> bool {
    purged_at > erase_by
}
