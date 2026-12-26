//! Which tables hold routers, which router rows are taken, and which surfaces an index keeps.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The physical surfaces of an index.
#[derive(Clone, Copy)]
pub enum Surfaces {
    /// Sections and the head.
    Plain,
    /// Those of a plain index, and the generations of its router.
    Routed,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn router_table(schema: bool, generations: bool, models: bool) -> bool {
    schema && (generations || models)
}

pub open spec fn taken<T>(in_order: bool, row: T) -> Option<T> {
    if in_order { Some(row) } else { None }
}
}

/// `generations` and `models` say whether the name is that of the one table or of the other.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> router_table(schema, generations, models),
))]
pub(crate) fn holds_routers(schema: bool, generations: bool, models: bool) -> bool {
    (generations || models) && schema
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == taken(in_order, row),
))]
pub(crate) fn committed_row<T>(in_order: bool, row: T) -> Option<T> {
    if !in_order { return None; }
    Some(row)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Routed <==> vector, out is Plain <==> !vector,
))]
pub(crate) fn surfaces(vector: bool) -> Surfaces {
    if vector { Surfaces::Routed } else { Surfaces::Plain }
}
