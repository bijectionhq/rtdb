//! What genesis may declare, and what is left to do for a declared birth.
//!
//! `verification/verus/w34_c05_steps` mounts this file and `rust/crates/cell` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a pool says of the name of a declaration.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Name {
    Bound,
    Moved,
    /// Dropped, or about to be.
    Ended,
}

/// How far the birth of a declaration is, by its route.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Progress {
    /// The route leads to another database.
    Conflict,
    Finished,
    Owed,
}

/// What an unfinished birth still needs.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Need {
    /// The name serves another database.
    Conflict,
    Moving,
    Ended,
    /// The database is there. Its birth has to be the declared one.
    Compare,
    Create,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn leads_elsewhere(routed: Option<u128>, declared: u128) -> bool {
    routed is Some && routed->0 != declared
}

/// Only a birth that no pool knows, or whose name is bound without a route, is made, and only in the declared pool.
pub(super) open spec fn creates(found: Option<(bool, Name)>, routed: bool, declared_pool: bool) -> bool {
    declared_pool && match found {
        None => true,
        Some((same, name)) => same && !routed && name is Bound,
    }
}

}

/// Whether a declaration names a database of its own. `new_name` and `new_id` say that no earlier one took them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!nil && new_name && new_id)))]
pub(super) fn is_distinct(nil: bool, new_name: bool, new_id: bool) -> bool {
    !nil && new_name && new_id
}

/// The declared creator must have a nonblank subject with no embedded NUL.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(blank || has_nul)))]
pub(super) fn named_creator(blank: bool, has_nul: bool) -> bool {
    !blank && !has_nul
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_genesis_creator_requires_text_and_excludes_nul() {
    assert!(named_creator(false, false));
    assert!(!named_creator(true, false));
    assert!(!named_creator(false, true));
    assert!(!named_creator(true, true));
}

/// A route to another database refuses even a declaration that was finished.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Conflict <==> leads_elsewhere(routed, declared),
    out is Finished <==> (!leads_elsewhere(routed, declared) && created),
    out is Owed <==> (!leads_elsewhere(routed, declared) && !created),
))]
pub(super) fn progress(routed: Option<u128>, declared: u128, created: bool) -> Progress {
    let elsewhere = match routed {
        Some(database) => database != declared,
        None => false,
    };
    if elsewhere {
        Progress::Conflict
    } else if created {
        Progress::Finished
    } else {
        Progress::Owed
    }
}

/// Where the name is looked up: where its route leads, or in the declared pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    routed matches Some(pool) ==> out == pool,
    routed is None ==> out == declared,
))]
pub(super) fn home<T>(routed: Option<T>, declared: T) -> T {
    match routed {
        Some(pool) => pool,
        None => declared,
    }
}

/// `found` is the name as the pool has it, with whether it is of the declared database. `declared_pool` says that the pool is
/// the declared one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Conflict <==> (found matches Some((same, _)) && !same),
    out is Create <==> creates(found, routed, declared_pool),
    out is Compare <==> (found matches Some((same, name)) && same && routed && !(name is Moved)),
    out is Ended <==> (found matches Some((same, name)) && same && !routed && name is Ended),
))]
pub(super) fn need(found: Option<(bool, Name)>, routed: bool, declared_pool: bool) -> Need {
    match found {
        Some((false, _)) => Need::Conflict,
        Some((true, Name::Moved)) => Need::Moving,
        Some((true, Name::Ended)) => if routed { Need::Compare } else { Need::Ended },
        Some((true, Name::Bound)) => if routed {
            Need::Compare
        } else if declared_pool {
            Need::Create
        } else {
            Need::Moving
        },
        None => if declared_pool { Need::Create } else { Need::Moving },
    }
}

/// Whether the answer to the order is the declared birth. `born` is the database that it names, with whether it is in the
/// declared pool, and is none for the answer to another order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> born == Some((declared, true))))]
pub(super) fn is_declared_birth(born: Option<(u128, bool)>, declared: u128) -> bool {
    match born {
        Some((database, in_pool)) => in_pool && database == declared,
        None => false,
    }
}
