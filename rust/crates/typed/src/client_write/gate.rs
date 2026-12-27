//! The table of what a client's write may touch: one line for each owner of rows and each kind of unit.
//!
//! `verification/verus/client_write` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a client's write arrives.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Caller {
    /// A SQL statement, a bulk load or a native `Transact`.
    Untyped,
    /// A typed submission or a part of a publication.
    Typed,
}

/// Who writes the rows of a table.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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
    /// The copies that retention holds keep.
    Hold,
    /// The typed tables of an application.
    Typed,
    /// Every other table.
    Untyped,
}

/// What the name of a table says about it. `bound` and `binding` hold only for tables of `rtdb`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Named {
    /// Only the engine writes it, by its schema or by its name in `rtdb`.
    pub engine: bool,
    /// Its schema holds typed tables.
    pub typed_schema: bool,
    pub registry: bool,
    /// A client can declare a typed table under this name.
    pub declared: bool,
    pub hold: bool,
    pub bound: bool,
    pub binding: bool,
}

/// What a write does to its table.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum UnitName {
    /// An entry that only a receipt carries.
    Receipt,
    /// A unit that only a binding issues.
    Binding,
    Free,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum UnitUse {
    /// A row carries it, or a removal depends on it.
    Attach,
    Erase,
}

/// Who writes the rows of the table with this name. A name outside the engine's schemas and the typed ones is the only
/// one that an untyped write reaches, and a name with several meanings takes the narrower owner.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Untyped <==> !named.engine && !named.typed_schema,
        named.engine ==> out is Engine,
        out is Typed ==> named.declared && !named.registry && !named.hold && !named.bound && !named.binding,
        !named.engine && named.typed_schema && named.registry ==> out is Registry,
        !named.engine && named.typed_schema && !named.registry ==> {
            &&& !named.declared ==> out is Index
            &&& named.declared && named.hold ==> out is Hold
            &&& named.declared && !named.hold && named.bound ==> out is Bounds
            &&& named.declared && !named.hold && !named.bound && named.binding ==> out is Bindings
        },
))]
pub fn owner_of(named: Named) -> Owner {
    if named.engine {
        Owner::Engine
    } else if !named.typed_schema {
        Owner::Untyped
    } else if named.registry {
        Owner::Registry
    } else if !named.declared {
        Owner::Index
    } else if named.hold {
        Owner::Hold
    } else if named.bound {
        Owner::Bounds
    } else if named.binding {
        Owner::Bindings
    } else {
        Owner::Typed
    }
}

/// Whether the judge posts the units of a row of `owner`: `seek::put_row` and `seek::remove_row` write an entry for each
/// unit beside the row, and an erase by unit names rows by these entries alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> owner is Bounds || owner is Bindings || owner is Hold || owner is Typed,
))]
pub fn posts_units(owner: Owner) -> bool {
    match owner {
        Owner::Bounds | Owner::Bindings | Owner::Hold | Owner::Typed => true,
        Owner::Engine | Owner::Registry | Owner::Index | Owner::Untyped => false,
    }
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

/// Whether a submission may hold an operation of the writer's own maintenance: a sweep of expired rows, a page of a bound's
/// ledger, or the end of an index stage. `writer` says that the writer submits it itself, and `page` that it is one
/// well-formed page and nothing else.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (writer && page)))]
pub fn may_maintain(writer: bool, page: bool) -> bool { writer && page }
