//! Which access bit of an assigned chain admits which verb.
//!
//! A suspension serves the acts that end or rewind a database, so Suspend, ReadSuspension and Resume need Recover, as Drop
//! and Restore do. The Verus area `lifecycle_access` proves that no other bit admits any of them, and that a chain over one
//! database gets only the acts that name a database that exists.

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

/// What the coverage of an assigned chain's leaf reaches.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum Reach {
    /// The whole cell.
    Cell,
    /// One database at its birth. The caller of [`lifecycle_admits`] compares it with the database that the order names.
    Database,
    /// Key ranges.
    Range,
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

/// The lifecycle acts on one database that exists. A Create names none, and a Split makes several out of one.
pub open spec fn on_one_database(verb: AccessVerb) -> bool {
    verb is Fork || verb is Restore || verb is Drop || verb is Suspend || verb is ReadSuspension || verb is Resume
}

/// A chain over one database needs Recover for each of them. Shape alone forks it only with the Export right, which is
/// another check.
pub open spec fn lifecycle_admitted(reach: Reach, bits: u8, verb: AccessVerb) -> bool {
    match reach {
        Reach::Cell => admitted(bits, verb),
        Reach::Database => bits & 8 != 0 && on_one_database(verb),
        Reach::Range => false,
    }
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

/// Whether a chain of this `reach` with the access `bits` admits the lifecycle `verb`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == lifecycle_admitted(reach, bits, verb)))]
pub const fn lifecycle_admits(reach: Reach, bits: u8, verb: AccessVerb) -> bool {
    match reach {
        Reach::Cell => admits(bits, verb),
        Reach::Database => match verb {
            AccessVerb::Fork | AccessVerb::Restore | AccessVerb::Drop | AccessVerb::Suspend
            | AccessVerb::ReadSuspension | AccessVerb::Resume => bits & RECOVER != 0,
            AccessVerb::Read | AccessVerb::Write | AccessVerb::Feed | AccessVerb::Create | AccessVerb::Split => false,
        },
        Reach::Range => false,
    }
}
