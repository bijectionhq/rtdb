//! Whether the index of a table can still hold an entry that expires.
//!
//! `verification/verus/w35_c02_steps` mounts this file, and its crate verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn stored(live: bool, flushed: bool, tries: bool) -> bool { live || flushed || tries }

}

/// Whether an index has rows anywhere: in a `live` segment, below a `flushed` version, or in the current `tries` of the catalog.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> stored(live, flushed, tries)))]
pub(super) fn holds_rows(live: bool, flushed: bool, tries: bool) -> bool {
    tries || flushed || live
}
