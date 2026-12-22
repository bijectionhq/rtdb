//! Which access bit of an assigned chain admits which verb.
//!
//! A suspension serves the acts that end or rewind a database, so Suspend, ReadSuspension and Resume need Recover, as Drop
//! and Restore do. The Verus area `lifecycle_access` proves that no other bit admits any of them.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const READ: u8 = 1;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const WRITE: u8 = 2;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const SHAPE: u8 = 4;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const RECOVER: u8 = 8;

/// One verb an assigned chain is checked for.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum AccessVerb {
    /// Reads of a database's rows, heads and footprint.
    Read,
    /// Appends under the writer epoch, and writer handoff.
    Write,
    /// A pool or range feed of the assigned interval.
    Feed,
    /// Lifecycle Create of a database of the pool.
    Create,
    /// Lifecycle Fork of a database of the pool, its discard and its attach.
    Fork,
    /// Lifecycle Restore of a database of the pool.
    Restore,
    /// Lifecycle Drop of a database of the pool.
    Drop,
    /// The terminal seal that splits a database's range.
    Split,
    /// The suspension that stops a database's commits, before its Drop, its Restore or its Resume.
    Suspend,
    /// The read of that suspension.
    ReadSuspension,
    /// The end of a suspension that the caller's own order began.
    Resume,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The bits of which a chain needs one.
pub open spec fn needed(verb: AccessVerb) -> (u8, u8) {
    match verb {
        AccessVerb::Read => (1, 1),
        AccessVerb::Write => (2, 2),
        AccessVerb::Feed => (1, 4),
        AccessVerb::Split => (4, 4),
        AccessVerb::Fork => (4, 8),
        AccessVerb::Create | AccessVerb::Restore | AccessVerb::Drop
        | AccessVerb::Suspend | AccessVerb::ReadSuspension | AccessVerb::Resume => (8, 8),
    }
}

pub open spec fn admitted(bits: u8, verb: AccessVerb) -> bool {
    bits & needed(verb).0 != 0 || bits & needed(verb).1 != 0
}

} // verus!

/// Whether the access `bits` admit `verb`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == admitted(bits, verb)))]
pub const fn admits(bits: u8, verb: AccessVerb) -> bool {
    match verb {
        AccessVerb::Read => bits & READ != 0,
        AccessVerb::Write => bits & WRITE != 0,
        AccessVerb::Feed => bits & READ != 0 || bits & SHAPE != 0,
        AccessVerb::Split => bits & SHAPE != 0,
        AccessVerb::Fork => bits & SHAPE != 0 || bits & RECOVER != 0,
        AccessVerb::Create | AccessVerb::Restore | AccessVerb::Drop => bits & RECOVER != 0,
        AccessVerb::Suspend => bits & RECOVER != 0,
        AccessVerb::ReadSuspension => bits & RECOVER != 0,
        AccessVerb::Resume => bits & RECOVER != 0,
    }
}
