//! What a replica makes of a page: whether it takes it, where it goes on from, and what stands in its own row.
//!
//! `verification/verus/w32_c10_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether caller-supplied operations leave the position table to the replica.
pub(super) enum Admission {
    Open,
    Reserved,
}

/// What a page is to the replica that stands at a position.
pub(super) enum Turn {
    /// The page goes on from somewhere else.
    Elsewhere,
    /// The page is the first one, so the table of the position comes with it.
    Define,
    GoOn,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn admitted(reserved: bool) -> Admission {
    if reserved { Admission::Reserved } else { Admission::Open }
}

pub(super) open spec fn turned(same: bool, defined: bool) -> Turn {
    if !same { Turn::Elsewhere } else if defined { Turn::GoOn } else { Turn::Define }
}

/// The position in what was read: no table and a table without a row both say that there is none.
pub(super) open spec fn standing<T>(stored: Option<Option<T>>) -> Option<T> {
    match stored {
        Some(row) => row,
        None => None,
    }
}

pub(super) open spec fn paired<T>(cut: Option<T>, cursor: Option<T>) -> Option<(T, T)> {
    if cut is Some && cursor is Some { Some((cut->Some_0, cursor->Some_0)) } else { None }
}

}

/// Both ordinary submissions and the rows supplied with a page must pass this check.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == admitted(reserved)))]
pub(super) fn admission(reserved: bool) -> Admission {
    if reserved {
        Admission::Reserved
    } else {
        Admission::Open
    }
}

/// `same` says that the page goes on from the position of the replica, and `defined` that the replica has its table.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == turned(same, defined)))]
pub(super) fn turn(same: bool, defined: bool) -> Turn {
    if !same {
        return Turn::Elsewhere;
    }
    if defined { Turn::GoOn } else { Turn::Define }
}

/// A dropped definition is absent at the selected cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> dropped == Some(false)))]
pub(super) fn has_definition(dropped: Option<bool>) -> bool {
    matches!(dropped, Some(false))
}

/// Whether the table of the position is there, with a row or without one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> *stored is Some))]
pub(super) fn is_defined<T>(stored: &Option<Option<T>>) -> bool {
    stored.is_some()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == standing(stored)))]
pub(super) fn position_of<T>(stored: Option<Option<T>>) -> Option<T> {
    match stored {
        Some(row) => row,
        None => None,
    }
}

/// A row is a position only with both of its columns.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == paired(cut, cursor)))]
pub(super) fn both<T>(cut: Option<T>, cursor: Option<T>) -> Option<(T, T)> {
    match (cut, cursor) {
        (Some(cut), Some(cursor)) => Some((cut, cursor)),
        _ => None,
    }
}

/// An empty table and an absent table have the same position but require different first writes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 <==> stored is Some,
    out.1 == standing(stored),
))]
pub(super) fn page_basis<T>(stored: Option<Option<T>>) -> (bool, Option<T>) {
    (is_defined(&stored), position_of(stored))
}

/// Keep caller operation indices stable and write the new position last.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@ == match definition {
        Some(op) => rows@.push(op).push(position),
        None => rows@.push(position),
    },
))]
pub(super) fn append_position<T>(mut rows: Vec<T>, definition: Option<T>, position: T) -> Vec<T> {
    if let Some(op) = definition { rows.push(op); }
    rows.push(position);
    rows
}
