//! How a page of one database's fired deadlines says that it is not the whole list.
//!
//! `verification/verus/due_page` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How many of `listed` entries a page of `limit` keeps, and whether the index holds more. The caller lists one entry past the
/// limit, so an entry the page leaves out is always seen.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 == (if listed > limit { limit } else { listed }),
        out.1 == (listed > limit),
))]
pub(super) fn due_page(listed: usize, limit: usize) -> (usize, bool) {
    if listed > limit { (limit, true) } else { (listed, false) }
}
