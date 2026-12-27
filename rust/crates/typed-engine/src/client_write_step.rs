//! The table and precise gate action of a mutation, and the authority issued after checking tables.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_typed_model::client_write::gate::{may_touch, Act, Caller, Owner};

/// The only table check a mutation requires, independently of the units it names.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Reach<T> {
    Table(T, Act),
    Maintenance,
    NoTable,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn put_action(bound: bool) -> Act {
    if bound { Act::PutBound } else { Act::Put }
}

pub(super) open spec fn permitted(owner: Owner, act: Act) -> bool {
    owner is Typed || (owner is Bindings && act is Define)
        || (owner is Hold && (act is Put || act is Remove))
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Reach::Table(table, Act::Define),
))]
pub(super) fn definition<T>(table: T) -> Reach<T> {
    Reach::Table(table, Act::Define)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Reach::Table(table, Act::Drop),
))]
pub(super) fn drop_table<T>(table: T) -> Reach<T> {
    Reach::Table(table, Act::Drop)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Reach::Table(table, Act::Remove),
))]
pub(super) fn removal<T>(table: T) -> Reach<T> {
    Reach::Table(table, Act::Remove)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Reach::Table(table, Act::Series),
))]
pub(super) fn series<T>(table: T) -> Reach<T> {
    Reach::Table(table, Act::Series)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Reach::Table(table, Act::Count),
))]
pub(super) fn counter<T>(table: T) -> Reach<T> {
    Reach::Table(table, Act::Count)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Reach::Table(table, put_action(bound)),
))]
pub(super) fn put<T>(table: T, bound: bool) -> Reach<T> {
    Reach::Table(table, if bound { Act::PutBound } else { Act::Put })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> permitted(owner, act),
))]
pub(super) fn typed_permission(owner: Owner, act: Act) -> bool {
    may_touch(Caller::Typed, owner, act)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if allowed { Some(token) } else { None },
))]
pub(super) fn clear<T>(allowed: bool, token: T) -> Option<T> {
    if allowed { Some(token) } else { None }
}
