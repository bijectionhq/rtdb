//! What becomes of the entry of an interest as a commit edits the slots of its row.
//!
//! `verification/verus/w40_c06_steps` mounts this file and `rust/crates/row-deadline-store` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a commit does with the entry of an interest that has a slot after it.
pub(super) enum EntryStep {
    /// Stores the entry that the commit decided.
    Write,
    /// Leaves the entry of the cut before.
    Keep,
    /// The slot stands without an entry, so the commit is refused.
    Missing,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn entry_of(declared: bool, decided: bool, kept: bool) -> EntryStep {
    if declared { EntryStep::Write } else if !decided && kept { EntryStep::Keep } else { EntryStep::Missing }
}

pub(super) open spec fn unasked(changed: bool, decided: bool) -> bool { changed && !decided }

}

/// `declared` says that the commit leaves an entry for the slot, `decided` that it decided interests at all, and `kept` that the
/// slot was there before. A commit that decided interests names each one that stands after it, so it keeps none unnamed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == entry_of(declared, decided, kept)))]
pub(super) fn entry_step(declared: bool, decided: bool, kept: bool) -> EntryStep {
    if declared {
        EntryStep::Write
    } else if kept && !decided {
        EntryStep::Keep
    } else {
        EntryStep::Missing
    }
}

/// Whether an entry changed in a commit that decided no interest.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> unasked(changed, decided)))]
pub(super) fn is_unasked(changed: bool, decided: bool) -> bool {
    changed && !decided
}

/// Whether an index holds more interests than a database may have.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held > most))]
pub(super) fn is_beyond(held: usize, most: usize) -> bool {
    held > most
}
