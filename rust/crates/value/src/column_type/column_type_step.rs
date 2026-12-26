//! Which sizes, dictionary keys and run ends a column can have.
//!
//! `verification/verus/w20_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::{ColumnKind, EndWidth, KeyWidth};

#[cfg(verus_keep_ghost)]
verus! {

/// The type of a column that holds such keys.
pub(super) open spec fn kind_of_key(width: KeyWidth) -> ColumnKind {
    match width {
        KeyWidth::Int8 => ColumnKind::Int8,
        KeyWidth::Int16 => ColumnKind::Int16,
        KeyWidth::Int32 => ColumnKind::Int32,
        KeyWidth::Int64 => ColumnKind::Int64,
        KeyWidth::UInt8 => ColumnKind::UInt8,
        KeyWidth::UInt16 => ColumnKind::UInt16,
        KeyWidth::UInt32 => ColumnKind::UInt32,
        KeyWidth::UInt64 => ColumnKind::UInt64,
    }
}

/// The type of a column that holds such run ends.
pub(super) open spec fn kind_of_end(width: EndWidth) -> ColumnKind {
    match width {
        EndWidth::Int16 => ColumnKind::Int16,
        EndWidth::Int32 => ColumnKind::Int32,
        EndWidth::Int64 => ColumnKind::Int64,
    }
}

pub(super) open spec fn is_integer(kind: ColumnKind) -> bool {
    kind is Int8 || kind is Int16 || kind is Int32 || kind is Int64
        || kind is UInt8 || kind is UInt16 || kind is UInt32 || kind is UInt64
}

}

/// The size that Arrow states, `None` for a negative one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> stated < 0,
        out matches Some(size) ==> size as int == stated as int,
))]
pub(super) fn size(stated: i32) -> Option<u32> {
    if stated < 0 { None } else { Some(stated as u32) }
}

/// The keys of a dictionary whose keys are of `kind`, `None` where these are no integers.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> is_integer(kind),
        out matches Some(width) ==> kind_of_key(width) == kind,
))]
pub(super) fn dictionary_keys(kind: ColumnKind) -> Option<KeyWidth> {
    match kind {
        ColumnKind::Int8 => Some(KeyWidth::Int8),
        ColumnKind::Int16 => Some(KeyWidth::Int16),
        ColumnKind::Int32 => Some(KeyWidth::Int32),
        ColumnKind::Int64 => Some(KeyWidth::Int64),
        ColumnKind::UInt8 => Some(KeyWidth::UInt8),
        ColumnKind::UInt16 => Some(KeyWidth::UInt16),
        ColumnKind::UInt32 => Some(KeyWidth::UInt32),
        ColumnKind::UInt64 => Some(KeyWidth::UInt64),
        _ => None,
    }
}

/// The run ends of a column whose ends are of `kind`, `None` for every type but the three that Arrow allows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> kind is Int16 || kind is Int32 || kind is Int64,
        out matches Some(width) ==> kind_of_end(width) == kind,
))]
pub(super) fn run_ends(kind: ColumnKind) -> Option<EndWidth> {
    match kind {
        ColumnKind::Int16 => Some(EndWidth::Int16),
        ColumnKind::Int32 => Some(EndWidth::Int32),
        ColumnKind::Int64 => Some(EndWidth::Int64),
        _ => None,
    }
}
