//! The side indexes that every host registers, and the order in which it does.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A side index that is part of this program.
pub(crate) enum BuiltIn {
    Search,
    Vector,
    Spatial,
    Ordered,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn plugin_place(kind: BuiltIn) -> int {
    match kind {
        BuiltIn::Search => 0,
        BuiltIn::Vector => 1,
        BuiltIn::Spatial => 2,
        BuiltIn::Ordered => 3,
    }
}

/// An ordered index adds no function to SQL.
pub(crate) open spec fn scalars_place(kind: BuiltIn) -> Option<int> {
    match kind {
        BuiltIn::Search => Some(0),
        BuiltIn::Spatial => Some(1),
        BuiltIn::Vector => Some(2),
        BuiltIn::Ordered => None,
    }
}
}

/// The plug-in registered at a place. There are four, and each has one place.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> at < 4,
        out matches Some(kind) ==> plugin_place(kind) == at,
))]
pub(crate) fn plugin_at(at: usize) -> Option<BuiltIn> {
    match at {
        0 => Some(BuiltIn::Search),
        1 => Some(BuiltIn::Vector),
        2 => Some(BuiltIn::Spatial),
        3 => Some(BuiltIn::Ordered),
        _ => None,
    }
}

/// The plug-in whose SQL functions are registered at a place.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> at < 3,
        out matches Some(kind) ==> scalars_place(kind) == Some(at as int),
))]
pub(crate) fn scalars_at(at: usize) -> Option<BuiltIn> {
    match at {
        0 => Some(BuiltIn::Search),
        1 => Some(BuiltIn::Spatial),
        2 => Some(BuiltIn::Vector),
        _ => None,
    }
}
