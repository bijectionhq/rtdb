//! What a caller hears of a database that it may not read, or that does not serve it here. Verus area `database_address`.
//!
//! An id that no database has and one of another tenant get the same answer, so nobody learns from an id alone that a
//! database exists, ended or moved.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How the check of a capability on a database ended.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum Confirmed {
    Admitted,
    /// The audience or the grant does not admit the caller.
    Refused,
    /// A register could not be read.
    Unread,
}

/// Whether the caller hears of the database by the rule for one that does not serve it here. A register that could not be
/// read refuses nobody, and the caller gets that error.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (confirmed is Refused)))]
pub(super) fn asks_elsewhere(confirmed: Confirmed) -> bool {
    match confirmed {
        Confirmed::Refused => true,
        Confirmed::Admitted | Confirmed::Unread => false,
    }
}

/// Why the registers bind an id to nothing that the caller may read.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum Unbound {
    /// No database has the id, its audience does not hold the caller, or nothing tells how it ended.
    Unknown,
    /// The audience holds the caller, and its grant says nothing of the name that the database was born with.
    Ungranted,
    /// A database that the caller may read ended, moved or is under way.
    Known,
}

/// Whether the caller is told what became of the database. Otherwise it hears that nothing is known of the id.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (unbound is Known)))]
pub(super) fn tells(unbound: Unbound) -> bool {
    match unbound {
        Unbound::Known => true,
        Unbound::Unknown | Unbound::Ungranted => false,
    }
}
