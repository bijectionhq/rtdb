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

/// The bundle must name the expected cell byte for byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (name is Some && name->Some_0@ == expected@),
))]
pub(super) fn bundle_cell(name: Option<&[u8]>, expected: &[u8]) -> bool {
    let Some(told) = name else { return false };
    let same = told == expected;
    #[cfg(verus_keep_ghost)]
    proof! { if same { assert(told@ =~= expected@); } }
    same
}

/// A bundle begins with the count of its five fields, and the first of them is the expected cell.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (fields == Some(5u64) && name is Some && name->Some_0@ == expected@),
))]
pub(super) fn bundle_head(fields: Option<u64>, name: Option<&[u8]>, expected: &[u8]) -> bool {
    has_fields(fields, 5) && bundle_cell(name, expected)
}

/// What the outcome of a submission claims to have on record.
pub(super) enum Claim {
    /// It claims no record.
    Nothing,
    /// There was a record, and its answer is erased.
    Erased,
    Recorded,
    /// No server that follows the protocol sends it for a submission.
    Foreign,
}

/// A refusal claims a record exactly where it names the cut of one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Recorded <==> names_cut,
    out is Nothing <==> !names_cut,
))]
pub(super) fn refusal_claim(names_cut: bool) -> Claim {
    if names_cut { Claim::Recorded } else { Claim::Nothing }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if held { None } else { Some(key) },
))]
pub(super) fn new_control<T>(held: bool, key: T) -> Option<T> {
    if held { None } else { Some(key) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bundle_names_are_exact_and_control_keys_are_kept_once() {
        assert!(!bundle_cell(None, b"cell"));
        assert!(!bundle_cell(Some(b"cell2"), b"cell"));
        assert!(bundle_cell(Some(b"cell"), b"cell"));
        assert!(bundle_head(Some(5), Some(b"cell"), b"cell"));
        assert!(!bundle_head(Some(4), Some(b"cell"), b"cell"));
        assert!(!bundle_head(Some(5), None, b"cell"));
        assert_eq!(new_control(false, 7), Some(7));
        assert_eq!(new_control(true, 7), None);
    }

    #[test]
    fn a_refusal_claims_a_record_only_with_its_cut() {
        assert!(matches!(refusal_claim(true), Claim::Recorded));
        assert!(matches!(refusal_claim(false), Claim::Nothing));
    }
}
