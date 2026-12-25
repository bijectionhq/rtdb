//! The scoping rule of SQL name resolution.
//!
//! A column name is looked up in the query's own scope first and then in each visible outer scope, outward.
//! The first scope that says anything about the name settles it: one column resolves it, several refuse it as
//! ambiguous, and a column of the grouped input that is not grouped refuses it. Only a scope that does not have
//! the name passes it outward, so an inner column shadows every outer one and an ambiguity never escapes outward.
//! Lean `RTDB.Query.Scoping` proves that from `scoping` (Verus area `sql_scoping`, link area `sql_scoping`).

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What one scope says about a name.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Lookup {
    /// Exactly one visible column has the name.
    Found,
    /// No column has it, here or in the grouped input.
    Missing,
    /// Several visible columns have it.
    Ambiguous,
    /// Only a column of the grouped input that is not grouped has it.
    Ungrouped,
}

/// Where the search for a name goes after one scope.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Scoping {
    /// To the next scope outward.
    Next,
    /// Nowhere: the scope's column is the name's.
    Resolve,
    /// Nowhere: the name is an error.
    Refuse,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: sql_scoping
pub open spec fn scoping_rule(lookup: Lookup) -> Scoping {
    match lookup {
        Lookup::Found => Scoping::Resolve,
        Lookup::Missing => Scoping::Next,
        Lookup::Ambiguous => Scoping::Refuse,
        Lookup::Ungrouped => Scoping::Refuse,
    }
}

}

/// The decision at one scope: only a missing name goes on outward.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == scoping_rule(lookup),
))]
// lean-link: sql_scoping = RTDB.Query.Scoping.scoping
pub fn scoping(lookup: Lookup) -> Scoping {
    match lookup {
        Lookup::Found => Scoping::Resolve,
        Lookup::Missing => Scoping::Next,
        Lookup::Ambiguous | Lookup::Ungrouped => Scoping::Refuse,
    }
}
