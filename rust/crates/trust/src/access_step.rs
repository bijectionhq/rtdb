//! Which access bit of an assigned chain admits which verb.
//!
//! An act stops, wakes, rewinds, ends or splits one database, reads its suspension, or reads or decides how the legal holds
//! of a lost one stand. Each act has a bit of its own, and only a chain over exactly one database orders one. So a grant signed for a
//! Resume permits no Drop, and coverage of the whole cell permits no act on anybody's database. A chain whose only right is to
//! retire pools orders nothing of any database, whatever its access. The Verus area `lifecycle_access` proves all three.
//! A name that a chain over one database binds begins with the id of that database, so two chains over different databases
//! never want one name.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const READ: u16 = 1;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const WRITE: u16 = 2;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const SHAPE: u16 = 4;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const RECOVER: u16 = 8;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const ERASE: u16 = 0x10;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const EXPORT: u16 = 0x20;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const SUSPEND: u16 = 0x40;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const READ_SUSPENSION: u16 = 0x80;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const RESUME: u16 = 0x100;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const RESTORE: u16 = 0x200;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const DROP: u16 = 0x400;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const DECIDE_LOSS_HOLDS: u16 = 0x800;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const SPLIT: u16 = 0x1000;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const READ_LOSS_HOLDS: u16 = 0x2000;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const RAISE_FLOOR: u16 = 0x4000;
/// The one right `RetirePool` in a set of rights.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const RETIRE_POOL: u16 = 0x40;
/// The byte `.`, which ends the owner in a name. No database id holds it.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const DOT: u8 = 0x2e;

/// One verb an assigned chain is checked for.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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
    /// Lifecycle Restore of one database.
    Restore,
    /// Lifecycle Drop of one database.
    Drop,
    /// The terminal seal that ends one database and leaves its range to its children.
    Split,
    /// The suspension that stops a database's commits, before its Drop, its Restore or its Resume.
    Suspend,
    /// The read of that suspension, and of the forks that the database has.
    ReadSuspension,
    /// The end of a suspension that the caller's own order began.
    Resume,
    /// The read of how the legal holds of a lost database stand. It decides nothing.
    ReadLossHolds,
    /// The decision about the legal holds of a lost database. It lets go what a hold can cover.
    DecideLossHolds,
    /// Ask the writer to advance one database's history floor, subject to all live holds.
    RaiseFloor,
}

/// What the coverage of an assigned chain's leaf reaches.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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
pub open spec fn needed(verb: AccessVerb) -> (u16, u16) {
    match verb {
        AccessVerb::Read => (1, 1),
        AccessVerb::Write => (2, 2),
        AccessVerb::Feed => (1, 4),
        AccessVerb::Fork => (4, 8),
        AccessVerb::Create => (8, 8),
        AccessVerb::Suspend => (0x40, 0x40),
        AccessVerb::ReadSuspension => (0x80, 0x80),
        AccessVerb::Resume => (0x100, 0x100),
        AccessVerb::Restore => (0x200, 0x200),
        AccessVerb::Drop => (0x400, 0x400),
        AccessVerb::DecideLossHolds => (0x800, 0x800),
        AccessVerb::Split => (0x1000, 0x1000),
        AccessVerb::ReadLossHolds => (0x2000, 0x2000),
        AccessVerb::RaiseFloor => (0x4000, 0x4000),
    }
}

pub open spec fn admitted(bits: u16, verb: AccessVerb) -> bool {
    bits & needed(verb).0 != 0 || bits & needed(verb).1 != 0
}

/// Some right in the set `rights` is another than the retirement of pools, which is 0x40.
pub open spec fn orders(rights: u16) -> bool {
    rights & !0x40u16 != 0
}

/// The rights order something of a database, and the access field holds `verb`. Neither says over which database.
pub open spec fn held(rights: u16, bits: u16, verb: AccessVerb) -> bool {
    orders(rights) && admitted(bits, verb)
}

/// The verbs that touch one database that exists, and need a chain over exactly that one.
pub open spec fn act(verb: AccessVerb) -> bool {
    verb is Suspend || verb is ReadSuspension || verb is Resume || verb is Restore || verb is Drop
        || verb is ReadLossHolds || verb is DecideLossHolds || verb is Split || verb is RaiseFloor
}

/// A chain over the cell creates and forks. One over a single database orders the acts on it, each with its own bit, and
/// with Recover creates it and forks it. A Create names the id and the birth key that the database will have. Shape alone
/// forks it only with the Export right, which is another check. A chain that only retires pools gets none of them.
pub open spec fn lifecycle_admitted(reach: Reach, rights: u16, bits: u16, verb: AccessVerb) -> bool {
    orders(rights) && match reach {
        Reach::Cell => !act(verb) && admitted(bits, verb),
        Reach::Database => (act(verb) && admitted(bits, verb)) || ((verb is Create || verb is Fork) && bits & 8 != 0),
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
pub const fn admits(bits: u16, verb: AccessVerb) -> bool {
    match verb {
        AccessVerb::Read => bits & READ != 0,
        AccessVerb::Write => bits & WRITE != 0,
        AccessVerb::Feed => bits & READ != 0 || bits & SHAPE != 0,
        AccessVerb::Fork => bits & SHAPE != 0 || bits & RECOVER != 0,
        AccessVerb::Create => bits & RECOVER != 0,
        AccessVerb::Suspend => bits & SUSPEND != 0,
        AccessVerb::ReadSuspension => bits & READ_SUSPENSION != 0,
        AccessVerb::Resume => bits & RESUME != 0,
        AccessVerb::Restore => bits & RESTORE != 0,
        AccessVerb::Drop => bits & DROP != 0,
        AccessVerb::DecideLossHolds => bits & DECIDE_LOSS_HOLDS != 0,
        AccessVerb::Split => bits & SPLIT != 0,
        AccessVerb::ReadLossHolds => bits & READ_LOSS_HOLDS != 0,
        AccessVerb::RaiseFloor => bits & RAISE_FLOOR != 0,
    }
}

/// Whether `verb` touches one database that exists, so that only a chain over exactly that one admits it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == act(verb)))]
pub const fn is_act(verb: AccessVerb) -> bool {
    match verb {
        AccessVerb::Suspend | AccessVerb::ReadSuspension | AccessVerb::Resume | AccessVerb::Restore | AccessVerb::Drop
        | AccessVerb::ReadLossHolds | AccessVerb::DecideLossHolds | AccessVerb::Split | AccessVerb::RaiseFloor => true,
        AccessVerb::Read | AccessVerb::Write | AccessVerb::Feed | AccessVerb::Create | AccessVerb::Fork => false,
    }
}

/// Whether a chain with these signed `rights` orders anything of a database. One that was signed to retire pools and for
/// nothing else does not, although the retirement also asks for the access Recover, which creates and forks.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == orders(rights)))]
pub const fn orders_databases(rights: u16) -> bool {
    rights & !RETIRE_POOL != 0
}

/// Whether a chain with these signed `rights` and access `bits` holds the access of the lifecycle `verb`, over whatever it
/// covers.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == held(rights, bits, verb)))]
pub const fn lifecycle_holds(rights: u16, bits: u16, verb: AccessVerb) -> bool {
    orders_databases(rights) && admits(bits, verb)
}

/// Whether a chain of this `reach` with these signed `rights` and access `bits` admits the lifecycle `verb`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == lifecycle_admitted(reach, rights, bits, verb)))]
pub const fn lifecycle_admits(reach: Reach, rights: u16, bits: u16, verb: AccessVerb) -> bool {
    if !orders_databases(rights) { return false; }
    match reach {
        Reach::Cell => !is_act(verb) && admits(bits, verb),
        Reach::Database => match verb {
            AccessVerb::Create | AccessVerb::Fork => bits & RECOVER != 0,
            _ => is_act(verb) && admits(bits, verb),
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
