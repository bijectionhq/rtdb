//! Which submission a publication target binds, where its tables lie, and what its parts carry.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// What one source says, and what the other says where the first is silent.
pub open spec fn first_of(one: Option<bool>, other: Option<bool>) -> Option<bool> {
    if one is Some { one } else { other }
}

}

/// Whether a target names this submission, and the submission asks for nothing that a publication cannot keep.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_database && same_key && !blinded && !fenced))]
pub(super) fn binds_target(same_database: bool, same_key: bool, blinded: bool, fenced: bool) -> bool {
    same_database && same_key && !blinded && !fenced
}

/// Whether a table is placed: a definition in the request comes before what was described or found so far.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == first_of(stated, held)))]
pub(super) fn known_place(stated: Option<bool>, held: Option<bool>) -> Option<bool> {
    match stated {
        Some(placed) => Some(placed),
        None => held,
    }
}

/// Whether the caller must describe a table, since no definition in the request places it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> known is None))]
pub(super) fn owes_description(known: Option<bool>) -> bool {
    match known {
        Some(_) => false,
        None => true,
    }
}

/// Whether a part states a second arm.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> condition || edits > 0))]
pub(super) fn has_second_arm(condition: bool, edits: usize) -> bool {
    condition || edits > 0
}

/// Whether neither arm of a submission erases, so that the publication ends without a terminal part.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> primary == 0 && second == 0))]
pub(super) fn has_no_terminal(primary: usize, second: usize) -> bool {
    primary == 0 && second == 0
}

/// The number that names a part.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == ordinal as int))]
pub(super) fn part_number(ordinal: usize) -> u64 {
    ordinal as u64
}
