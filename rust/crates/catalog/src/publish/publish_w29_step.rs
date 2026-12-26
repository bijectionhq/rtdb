//! What a publication does to a table, and which derived files a live trie holds already.
//!
//! `verification/verus/w29_c13_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The first publication that took a file decides when it stopped being live.
pub(super) open spec fn first_taken(removed: Option<u64>, at: u64) -> u64 {
    if removed is Some { removed->0 } else { at }
}

/// A publication without a tail flushes nothing.
pub(super) open spec fn flushed_to(tail: Option<u64>, flushed: u64) -> u64 {
    if tail is Some { tail->0 } else { flushed }
}

}

/// When a file that a publication at `at` takes stopped being live.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == first_taken(removed, at)))]
pub(super) fn taken_at(removed: Option<u64>, at: u64) -> u64 {
    match removed {
        Some(first) => first,
        None => at,
    }
}

/// Through which version the table is flushed after a publication whose tail ends at `tail`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == flushed_to(tail, flushed)))]
pub(super) fn flushed_through(tail: Option<u64>, flushed: u64) -> u64 {
    match tail {
        Some(end) => end,
        None => flushed,
    }
}

/// Whether a trie holds an index section already: built, or by a backfill that yields to no new one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (built || outranks)))]
pub(super) fn section_held(built: bool, outranks: bool) -> bool {
    built || outranks
}

/// Whether one derived file of a trie stands for a new one: by its name, or by its logical slot unless the record retires it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (same_name || (!retired && slotted && same_slot)),
))]
pub(super) fn artefact_held(same_name: bool, retired: bool, slotted: bool, same_slot: bool) -> bool {
    same_name || (!retired && slotted && same_slot)
}

/// Whether a derivation brought a name that no derivation before it did.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> before != after))]
pub(super) fn adds(before: usize, after: usize) -> bool {
    before != after
}
