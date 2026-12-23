//! Which access bit of an assigned chain admits which verb.
//!
//! A suspension serves the acts that end or rewind a database, so Suspend, ReadSuspension and Resume need Recover, as Drop
//! and Restore do. The Verus area `lifecycle_access` proves that no other bit admits any of them, and that a chain over one
//! database gets only the acts on that database: its birth, those that order something of it, its split and the decision about
//! the holds on what is left of it. That decision has a bit of its own, which gives nothing else and counts over one database only. A name that such a chain binds begins with the id
//! of its database, so two chains over different databases never want one name.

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
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const DECIDE_LOSS_HOLDS: u8 = 64;
/// The byte `.`, which ends the owner in a name. No database id holds it.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const DOT: u8 = 0x2e;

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
    /// Lifecycle Create of a database.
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
    /// The read of that suspension, and of the forks that the database has.
    ReadSuspension,
    /// The end of a suspension that the caller's own order began.
    Resume,
    /// The decision about the legal holds on what is left of a lost database, and the question how it stands.
    DecideLossHolds,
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
        AccessVerb::DecideLossHolds => (64, 64),
    }
}

pub open spec fn admitted(bits: u8, verb: AccessVerb) -> bool {
    bits & needed(verb).0 != 0 || bits & needed(verb).1 != 0
}

/// The lifecycle acts on one database that need Recover. A Create names the id and the birth key that the database will have.
pub open spec fn recovers_one_database(verb: AccessVerb) -> bool {
    verb is Create || verb is Fork || verb is Restore || verb is Drop || verb is Suspend || verb is ReadSuspension || verb is Resume
}

/// A chain over one database needs Recover for each of them, and Shape to split that database. Shape alone forks it only
/// with the Export right, which is another check. No chain over the cell decides about a loss: the bit counts only for the one
/// database that the chain names.
pub open spec fn lifecycle_admitted(reach: Reach, bits: u8, verb: AccessVerb) -> bool {
    match reach {
        Reach::Cell => admitted(bits, verb) && !(verb is DecideLossHolds),
        Reach::Database => (bits & 8 != 0 && recovers_one_database(verb)) || (bits & 4 != 0 && verb is Split)
            || (bits & 64 != 0 && verb is DecideLossHolds),
        Reach::Range => false,
    }
}

/// `name` is `owner`, a dot and at least one more byte.
pub open spec fn name_under(owner: Seq<u8>, name: Seq<u8>) -> bool {
    &&& name.len() > owner.len() + 1
    &&& name[owner.len() as int] == DOT
    &&& forall|i: int| 0 <= i < owner.len() ==> #[trigger] name[i] == owner[i]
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
        AccessVerb::DecideLossHolds => bits & DECIDE_LOSS_HOLDS != 0,
    }
}

/// Whether a chain of this `reach` with the access `bits` admits the lifecycle `verb`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == lifecycle_admitted(reach, bits, verb)))]
pub const fn lifecycle_admits(reach: Reach, bits: u8, verb: AccessVerb) -> bool {
    match reach {
        Reach::Cell => match verb {
            AccessVerb::DecideLossHolds => false,
            _ => admits(bits, verb),
        },
        Reach::Database => match verb {
            AccessVerb::Create | AccessVerb::Fork | AccessVerb::Restore | AccessVerb::Drop | AccessVerb::Suspend
            | AccessVerb::ReadSuspension | AccessVerb::Resume => bits & RECOVER != 0,
            AccessVerb::DecideLossHolds => bits & DECIDE_LOSS_HOLDS != 0,
            AccessVerb::Split => bits & SHAPE != 0,
            AccessVerb::Read | AccessVerb::Write | AccessVerb::Feed => false,
        },
        Reach::Range => false,
    }
}

/// Whether `name` belongs to `owner`: it is `<owner>.<rest>`, where the rest is not empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == name_under(owner@, name@)))]
pub fn is_name_under(owner: &[u8], name: &[u8]) -> bool {
    if name.len() <= owner.len() || name.len() - owner.len() < 2 || name[owner.len()] != DOT { return false; }
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= owner@.len(),
            name@.len() > owner@.len() + 1,
            name@[owner@.len() as int] == DOT,
            forall|j: int| 0 <= j < i ==> #[trigger] name@[j] == owner@[j],
        decreases owner@.len() - i,
    ))]
    while i < owner.len() {
        if name[i] != owner[i] { return false; }
        i += 1;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::is_name_under;

    #[test]
    fn a_name_belongs_to_the_owner_that_it_begins_with() {
        assert!(is_name_under(b"ab", b"ab.x"));
        for name in ["", "a", "ab", "ab.", "abx", "ab-x", "cb.x", "abc.x"] {
            assert!(!is_name_under(b"ab", name.as_bytes()), "{name}");
        }
    }
}
