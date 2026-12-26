//! Where a written row is placed, and when its locality value places it.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where a table places its rows.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Placing<C> {
    Home,
    /// At the place of the value that this column holds.
    ByColumn(C),
    ById,
}

/// Why a locality value places no row.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum LocalityRefusal {
    /// The document states none.
    Needed,
    /// It is of a type that no id takes.
    Untyped,
}

/// How a table of this class and with this locality column places a row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if home { Placing::Home } else {
        match column { Some(column) => Placing::ByColumn(column), None => Placing::ById }
    },
))]
pub(crate) fn placing<C>(home: bool, column: Option<C>) -> Placing<C> {
    if home {
        return Placing::Home;
    }
    match column {
        Some(column) => Placing::ByColumn(column),
        None => Placing::ById,
    }
}

/// Whether a value that the document holds states a place.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!null && !undefined),
))]
pub(crate) fn states_place(null: bool, undefined: bool) -> bool {
    !null && !undefined
}

/// The id that a stated value is read as, or why there is none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match id {
        None => Err(LocalityRefusal::Needed),
        Some(Err(_)) => Err(LocalityRefusal::Untyped),
        Some(Ok(id)) => Ok(id),
    },
))]
pub(crate) fn locality_id<T, E>(id: Option<Result<T, E>>) -> Result<T, LocalityRefusal> {
    match id {
        None => Err(LocalityRefusal::Needed),
        Some(Err(_)) => Err(LocalityRefusal::Untyped),
        Some(Ok(id)) => Ok(id),
    }
}
