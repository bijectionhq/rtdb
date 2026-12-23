//! Whether a caller of the hosted lifecycle reaches a database. Verus area `hosted_reach`.
//!
//! A grant over the whole cell says nothing of whose a database is, so a caller with a capability must also stand in the
//! audience that the birth recorded. An operator of the cell presents no capability and belongs to no audience.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the birth record of a database says of the caller.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) struct Born {
    /// The caller is in the audience of the database.
    pub(super) admits: bool,
    /// The grant covers the database, by its id and its birth key.
    pub(super) covers: bool,
    /// The database was given to somebody. A prepared fork was not.
    pub(super) attached: bool,
}

/// What the caller wants of the database.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum Wants {
    /// To order something of it, or to read its state.
    Order,
    /// To name it as the source of a copy or of a split, which the grant need not cover.
    Source,
    /// To see it named among the forks of a database that the caller reaches.
    ForkName,
}

/// `hosted` says that the caller presents a capability. Without a record of the birth there is no audience, and the answer is
/// that of another tenant's database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !hosted ==> out,
        hosted && born is None ==> !out,
        hosted ==> (born matches Some(born) ==> out == match wants {
            Wants::Order => born.admits && born.covers,
            Wants::Source => born.admits,
            Wants::ForkName => born.admits || !born.attached,
        }),
))]
pub(super) fn reaches(hosted: bool, born: Option<Born>, wants: Wants) -> bool {
    if !hosted {
        return true;
    }
    match born {
        None => false,
        Some(born) => match wants {
            Wants::Order => born.admits && born.covers,
            Wants::Source => born.admits,
            Wants::ForkName => born.admits || !born.attached,
        },
    }
}
