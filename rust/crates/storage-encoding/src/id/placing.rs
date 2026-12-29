//! Which value places a row, and whether a write keys it.
//!
//! The decision and staging take a row's iid through [`locality`], so they key it alike.
//!
//! `verification/verus/row_placing` mounts this file; the link area `row_placing` proves `placing` and `keying` equal to
//! Lean `RTDB.Writer.PlacedKeys.rowIid` and `keyPlaced`, and `addressing` to the choice in `PlacedDelete.keyPlacedDelete`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a table's placement class takes a row's place from.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: row_placing
pub enum PlacedBy {
    /// Nothing: the row keeps its iid at `Home`.
    Home,
    /// Its `_id`.
    Id,
    /// Its value in another column.
    Column,
}

/// The value that places a row.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: row_placing
pub enum Locality<I> {
    Home,
    At(I),
    /// The write names no value in the column that places the row.
    Missing,
}

/// What a write of a row notes for the decision.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: row_placing
pub enum Keyed {
    /// Nothing: a home row's iid follows from its `_id`.
    Nothing,
    /// The write names the row by `_id` alone, from which its place does not follow.
    Refused,
    /// The row's iid.
    Row,
}

/// Where a delete or an erase addresses its row.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: row_placing
pub enum Addressed<I> {
    /// By its `_id`, from which its iid follows.
    ById,
    At(I),
    /// Neither the write nor an earlier one of the decision says where the row is.
    Refused,
}

#[cfg(verus_keep_ghost)]
verus! {

/// `held` is the value the write holds in the column that places the row.
// lean-link: row_placing = RTDB.Writer.PlacedKeys.rowIid
pub open spec fn placing<I>(by: PlacedBy, id: I, held: Option<I>) -> Locality<I> {
    match by {
        PlacedBy::Home => Locality::Home,
        PlacedBy::Id => Locality::At(id),
        PlacedBy::Column => match held {
            Some(value) => Locality::At(value),
            None => Locality::Missing,
        },
    }
}

/// `cells` says that the write holds the row's cells.
// lean-link: row_placing = RTDB.Writer.PlacedKeys.keyPlaced
pub open spec fn keying(by: PlacedBy, cells: bool) -> Keyed {
    match by {
        PlacedBy::Home => Keyed::Nothing,
        PlacedBy::Id => Keyed::Row,
        PlacedBy::Column => if cells { Keyed::Row } else { Keyed::Refused },
    }
}

/// `named` is the iid at the locality value that the write names, and `noted` the one that an earlier write of the
/// decision keyed the row at.
// lean-link: row_placing = RTDB.Writer.PlacedDelete.keyPlacedDelete
pub open spec fn addressing<I>(by: PlacedBy, named: Option<I>, noted: Option<I>) -> Addressed<I> {
    match by {
        PlacedBy::Home => Addressed::ById,
        PlacedBy::Id => Addressed::ById,
        PlacedBy::Column => match named {
            Some(iid) => Addressed::At(iid),
            None => match noted {
                Some(iid) => Addressed::At(iid),
                None => Addressed::Refused,
            },
        },
    }
}

} // verus!

/// The value that places the row `id`, where the write holds `held` in the column that places its table.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == placing(by, id, held),
))]
pub fn locality<I>(by: PlacedBy, id: I, held: Option<I>) -> Locality<I> {
    match by {
        PlacedBy::Home => Locality::Home,
        PlacedBy::Id => Locality::At(id),
        PlacedBy::Column => match held {
            Some(value) => Locality::At(value),
            None => Locality::Missing,
        },
    }
}

/// What a write notes, where `cells` says that it holds the row's cells.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == keying(by, cells),
))]
pub fn keyed(by: PlacedBy, cells: bool) -> Keyed {
    match by {
        PlacedBy::Home => Keyed::Nothing,
        PlacedBy::Id => Keyed::Row,
        PlacedBy::Column => if cells { Keyed::Row } else { Keyed::Refused },
    }
}

/// Where a delete or an erase addresses its row: at the place it names, else where the decision keyed the row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == addressing(by, named, noted),
))]
pub fn addressed<I>(by: PlacedBy, named: Option<I>, noted: Option<I>) -> Addressed<I> {
    match by {
        PlacedBy::Home | PlacedBy::Id => Addressed::ById,
        PlacedBy::Column => match (named, noted) {
            (Some(iid), _) => Addressed::At(iid),
            (None, Some(iid)) => Addressed::At(iid),
            (None, None) => Addressed::Refused,
        },
    }
}
