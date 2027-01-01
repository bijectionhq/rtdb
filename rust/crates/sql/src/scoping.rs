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
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lookup<T> {
    /// Exactly one visible column has the name.
    Found(T),
    /// No column has it, here or in the grouped input.
    Missing,
    /// Several visible columns have it.
    Ambiguous,
    /// Only a column of the grouped input that is not grouped has it.
    Ungrouped,
}

/// The two reasons a scope can stop a name search without producing a field.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScopeError { Ambiguous, Ungrouped }

/// Where the search for a name goes after one scope.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Scoping<T> {
    /// To the next scope outward.
    Next,
    /// Nowhere: the scope's column is the name's.
    Resolve(T),
    /// Nowhere: the name is an error.
    Refuse(ScopeError),
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: sql_scoping
pub open spec fn scoping_rule<T>(lookup: Lookup<T>) -> Scoping<T> {
    match lookup {
        Lookup::Found(column) => Scoping::Resolve(column),
        Lookup::Missing => Scoping::Next,
        Lookup::Ambiguous => Scoping::Refuse(ScopeError::Ambiguous),
        Lookup::Ungrouped => Scoping::Refuse(ScopeError::Ungrouped),
    }
}

}

/// The decision at one scope: only a missing name goes on outward.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == scoping_rule(lookup),
))]
// lean-link: sql_scoping = RTDB.Query.Scoping.decision
pub fn scoping<T>(lookup: Lookup<T>) -> Scoping<T> {
    match lookup {
        Lookup::Found(field) => Scoping::Resolve(field),
        Lookup::Missing => Scoping::Next,
        Lookup::Ungrouped => Scoping::Refuse(ScopeError::Ungrouped),
        Lookup::Ambiguous => Scoping::Refuse(ScopeError::Ambiguous),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_scope_returns_the_owned_field_or_its_specific_refusal() {
    let field = String::from("inner");
    assert_eq!(scoping(Lookup::Found(field)), Scoping::Resolve(String::from("inner")));
    assert_eq!(scoping(Lookup::<String>::Missing), Scoping::Next);
    assert_eq!(scoping(Lookup::<String>::Ambiguous), Scoping::Refuse(ScopeError::Ambiguous));
    assert_eq!(scoping(Lookup::<String>::Ungrouped), Scoping::Refuse(ScopeError::Ungrouped));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match decision {
        Scoping::Next => Ok(None),
        Scoping::Resolve(field) => Ok(Some(field)),
        Scoping::Refuse(issue) => Err(issue),
    },
))]
pub(crate) fn resolution<T>(decision: Scoping<T>) -> Result<Option<T>, ScopeError> {
    match decision {
        Scoping::Resolve(field) => Ok(Some(field)),
        Scoping::Refuse(issue) => Err(issue),
        Scoping::Next => Ok(None),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_missing_names_continue_outward() {
    assert_eq!(resolution(scoping(Lookup::Found(2))), Ok(Some(2)));
    assert_eq!(resolution(scoping(Lookup::<u8>::Ambiguous)), Err(ScopeError::Ambiguous));
    assert_eq!(resolution(scoping(Lookup::<u8>::Missing)), Ok(None));
}
