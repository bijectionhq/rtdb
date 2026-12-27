//! Which keys join the anchors of a cell, how a pool key is framed, and when a page shows its cut committed.
//!
//! `verification/verus/w40_c06_steps` mounts this file and `rust/crates/client` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What becomes of a pool key that a caller adds to its anchors.
pub(super) enum KeyStep {
    /// The key is one of another cell.
    Foreign,
    Held,
    New,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn key_step(here: bool, held: bool) -> KeyStep {
    if !here { KeyStep::Foreign } else if held { KeyStep::Held } else { KeyStep::New }
}

}

/// A key of another cell never joins, and one that is there joins once.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == key_step(here, held)))]
pub(super) fn joins(here: bool, held: bool) -> KeyStep {
    if !here {
        KeyStep::Foreign
    } else if held {
        KeyStep::Held
    } else {
        KeyStep::New
    }
}

/// Whether the anchors hold a key at all.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> keys > 0))]
pub(super) fn names_key(keys: usize) -> bool {
    keys != 0
}

/// Whether the bytes begin a list of exactly `expected` fields.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> found == Some(expected)))]
pub(super) fn has_fields(found: Option<u64>, expected: u64) -> bool {
    match found {
        Some(fields) => fields == expected,
        None => false,
    }
}

/// Whether a page shows its cut committed. `signed` is None for a page without a signature, and otherwise says whether the
/// signature vouches for a commit. So a page that signs nothing never passes for one that does.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> signed == Some(true)))]
pub(super) fn shows_committed(signed: Option<bool>) -> bool {
    match signed {
        Some(committed) => committed,
        None => false,
    }
}
