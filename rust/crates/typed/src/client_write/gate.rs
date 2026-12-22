//! The table of what a client's write may touch: one line for each owner of rows and each kind of unit.
//!
//! `verification/verus/client_write` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a client's write arrives.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub enum Caller {
    /// A SQL statement, a bulk load or a native `Transact`.
    Untyped,
    /// A typed submission or a part of a publication.
    Typed,
}

/// Who writes the rows of a table.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub enum Owner {
    /// Receipts, batch times, counts, unit markers and the catalog.
    Engine,
    /// The registry of typed definitions.
    Registry,
    /// The index entries of a typed table.
    Index,
    /// The ledgers of the bounds.
    Bounds,
    /// The bindings of erasure units.
    Bindings,
    /// The copies that legal holds keep.
    Hold,
    /// The typed tables of an application.
    Typed,
    /// Every other table.
    Untyped,
}

/// What a write does to its table.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub enum Act {
    Define,
    Drop,
    Put,
    /// A put that also binds erasure units.
    PutBound,
    Remove,
    Count,
    Series,
}

/// What a unit names.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub enum UnitName {
    /// An entry that only a receipt carries.
    Receipt,
    /// A unit that only a binding issues.
    Binding,
    Free,
}

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub enum UnitUse {
    /// A row carries it, or a removal depends on it.
    Attach,
    Erase,
}

/// Whether `caller` may do `act` to a table of `owner`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        caller is Untyped ==> out == (owner is Untyped),
        owner is Engine ==> !out,
        owner is Registry ==> !out,
        owner is Index ==> !out,
        owner is Bounds ==> !out,
        owner is Bindings ==> out == (caller is Typed && act is Define),
        owner is Hold ==> out == (caller is Typed && (act is Put || act is Remove)),
        owner is Typed ==> out == (caller is Typed),
        owner is Untyped ==> out == (caller is Untyped),
))]
pub fn may_touch(caller: Caller, owner: Owner, act: Act) -> bool {
    let typed = match caller {
        Caller::Typed => true,
        Caller::Untyped => false,
    };
    match owner {
        Owner::Engine => false,
        Owner::Registry => false,
        Owner::Index => false,
        Owner::Bounds => false,
        Owner::Bindings => typed && match act { Act::Define => true, _ => false },
        Owner::Hold => typed && match act { Act::Put | Act::Remove => true, _ => false },
        Owner::Typed => typed,
        Owner::Untyped => !typed,
    }
}

/// Whether a client may name a unit of this kind for this use.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        unit is Receipt ==> !out,
        unit is Binding ==> out == (used is Erase),
        unit is Free ==> out,
))]
pub fn may_name(used: UnitUse, unit: UnitName) -> bool {
    match unit {
        UnitName::Receipt => false,
        UnitName::Binding => match used { UnitUse::Erase => true, UnitUse::Attach => false },
        UnitName::Free => true,
    }
}
