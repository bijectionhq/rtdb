//! What a caller hears of a database that it may not read, or that does not serve it here. Verus area `database_address`.
//!
//! An id that no database has and one of another tenant get the same answer, so nobody learns from an id alone that a
//! database exists, ended or moved.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How the check of a capability on a database ended.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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

/// What a capability is told of the pool that serves a database which it may read.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum PoolTold {
    /// Its name and route generation.
    Named,
    /// Only that it lies outside the ceiling, so that the caller can ask for a wider one.
    OutsideCeiling,
}

/// A pool is named only to a caller whose ceiling covers it. `ceiling` is absent for a configured account, whose grants name
/// databases and no pools.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Named <==> ceiling !== Some(false)))]
pub(super) fn pool_told(ceiling: Option<bool>) -> PoolTold {
    match ceiling {
        Some(false) => PoolTold::OutsideCeiling,
        None | Some(true) => PoolTold::Named,
    }
}

/// How the grants of a configured account answer for the name of a database.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum NameGrant {
    /// The database has no name that a grant could hold.
    Unnamed,
    Covered,
    /// No grant names the database.
    Ungranted,
    /// A grant names it and does not reach as far as the question, or the grants could not be judged.
    Refused,
}

/// Whether a grant names the database. `None` tells the caller the refusal itself: a refusal for a name that no grant holds
/// would show that the id has a database.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (match grant {
    NameGrant::Covered => Some(true),
    NameGrant::Unnamed | NameGrant::Ungranted => Some(false),
    NameGrant::Refused => None,
})))]
pub(super) fn names(grant: NameGrant) -> Option<bool> {
    match grant {
        NameGrant::Covered => Some(true),
        NameGrant::Unnamed | NameGrant::Ungranted => Some(false),
        NameGrant::Refused => None,
    }
}
