//! What the engine in memory serves, and what it answers to a program that needs more.
//!
//! `verification/verus/w32_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialOrd, Ord, Hash))]
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
pub enum Capability {
    /// Rows by the order of a key.
    Ordered,
    /// Counts and sums of a group.
    Total,
    Spatial,
    Text,
    Vector,
    /// The stored result of a query that the writer keeps up to date.
    MaintainedView,
    /// The database as it was at an earlier cut, in place of what it is.
    Restore,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
pub enum Support {
    Present,
    /// It belongs here and is not built yet.
    Missing,
    /// Another part of the system has it, and this one never will.
    OutOfScope,
}

/// A program needs what this engine does not have.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
pub struct Unsupported {
    pub capability: Capability,
    pub support: Support,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn served(capability: Capability) -> Support {
    if capability is MaintainedView {
        Support::Missing
    } else if capability is Restore {
        Support::OutOfScope
    } else {
        Support::Present
    }
}

}

/// A vector search compares every vector of the rows that its filter admits. So it is exact, and its time grows with them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == served(capability)))]
pub fn support(capability: Capability) -> Support {
    match capability {
        Capability::Ordered | Capability::Total | Capability::Spatial | Capability::Text | Capability::Vector => Support::Present,
        Capability::MaintainedView => Support::Missing,
        // A family directory orders the lifecycle of its members, also this. The log of one database only goes on.
        Capability::Restore => Support::OutOfScope,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> served(capability) is Present,
    out matches Err(why) ==> why.capability == capability && why.support == served(capability),
))]
pub fn require(capability: Capability) -> Result<(), Unsupported> {
    match support(capability) {
        Support::Present => Ok(()),
        lacking => Err(Unsupported { capability, support: lacking }),
    }
}
