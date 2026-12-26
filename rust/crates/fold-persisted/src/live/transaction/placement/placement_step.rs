//! Which cell of a document states a locality value, and where a SQL row without one lies.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The place key and the cell of a row. A row without a locality value has the empty key, at home.
pub open spec fn lies_at<C>(placed: Option<(Seq<u8>, C)>, home: C) -> (Seq<u8>, C) {
    match placed { Some(placed) => placed, None => (Seq::empty(), home) }
}

pub open spec fn key_and_cell<C>(placed: Option<(Vec<u8>, C)>) -> Option<(Seq<u8>, C)> {
    match placed { Some((key, cell)) => Some((key@, cell)), None => None }
}

} // verus!

/// The value of a cell that holds one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if absent { None } else { Some(value) },
))]
pub(crate) fn stated<V>(absent: bool, value: V) -> Option<V> {
    if absent { None } else { Some(value) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out.0@, out.1) == lies_at(key_and_cell(placed), home),
))]
pub(crate) fn placed_or_home<C>(placed: Option<(Vec<u8>, C)>, home: C) -> (Vec<u8>, C) {
    match placed {
        Some(placed) => placed,
        None => (Vec::new(), home),
    }
}
