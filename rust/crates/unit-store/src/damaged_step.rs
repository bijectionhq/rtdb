//! What a store remembers of the damaged objects that it told of, and when an error names its object.
//!
//! `verification/verus/w26_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the memory of the told objects does with one more damaged object.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Memory {
    /// The object was told, and is not told again.
    Told,
    /// The object is told and remembered beside the others.
    Adds,
    /// The object is told, and remembered alone: the memory was full.
    StartsAnew,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Only an object that was told is passed over, and nothing is forgotten before the memory is full.
pub(super) open spec fn step_for(told: bool, held: int, limit: int) -> Memory {
    if told { Memory::Told } else if held >= limit { Memory::StartsAnew } else { Memory::Adds }
}

/// How many objects are remembered after the step.
pub(super) open spec fn remembered(step: Memory, held: int) -> int {
    match step {
        Memory::Told => held,
        Memory::Adds => held + 1,
        Memory::StartsAnew => 1,
    }
}

}

/// What to do with a damaged object, where `held` objects are remembered and `limit` is the most that may be.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == step_for(told, held as int, limit as int),
    0 < limit && held <= limit ==> remembered(out, held as int) <= limit,
))]
pub(super) fn remembering(told: bool, held: usize, limit: usize) -> Memory {
    if told {
        Memory::Told
    } else if held >= limit {
        Memory::StartsAnew
    } else {
        Memory::Adds
    }
}

/// Whether the error of a read gets the name of its object: only one that tells of damage, and that has no name yet.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (damaged && !named)))]
pub(super) fn names_object(damaged: bool, named: bool) -> bool {
    damaged && !named
}
