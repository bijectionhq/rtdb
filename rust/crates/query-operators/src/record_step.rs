//! Which columns an Arrow record can carry, and what its reservation pays for each.
//!
//! `verification/verus/w26_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::batch_shape::{RecordCharge, record_charge, record_header, record_layout};

#[cfg(verus_keep_ghost)]
verus! {

/// A charge that no address space holds is none.
pub(super) open spec fn charge(bytes: int) -> Option<usize> {
    if 0 <= bytes <= usize::MAX { Some(bytes as usize) } else { None }
}

pub(super) open spec fn resident(array: Option<usize>) -> int {
    match array { Some(bytes) => bytes as int, None => 0 }
}

/// What a record holds before its first column: its schema and its own header.
pub(super) open spec fn header() -> int { 8192 }

}

/// Whether each column has the one field that names it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> columns == fields))]
pub(super) fn one_field_each(columns: usize, fields: usize) -> bool {
    columns == fields
}

/// The reservation that a record opens with, over the bound of its schema.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == charge(schema + header())))]
pub(super) fn opening_charge(schema: usize) -> Option<usize> {
    record_header(schema)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> description == Some((false, true))))]
pub(super) fn is_carried(description: Option<(bool, bool)>) -> bool {
    record_layout(description)
}

/// A direct column needs no fragment storage.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == Some((vector, None::<S>))))]
pub(super) fn direct<V, S>(vector: V) -> Option<(V, Option<S>)> {
    Some((vector, None))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (vector, Some(scratch))))]
pub(super) fn gathered<V, S>(vector: V, scratch: S) -> (V, Option<S>) {
    (vector, Some(scratch))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == Some((field, scratch))))]
pub(super) fn borrowed_charge<S>(field: usize, scratch: Option<S>) -> Option<(usize, Option<S>)> {
    record_charge(field, RecordCharge::Borrowed(scratch))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> array + field <= usize::MAX,
    out matches Some(pair) ==> pair.0 == resident(Some(array)) + field && pair.1 is None,
))]
pub(super) fn owned_charge<S>(field: usize, array: usize) -> Option<(usize, Option<S>)> {
    record_charge(field, RecordCharge::Owned(array))
}

/// Even a zero-column record has an explicit length.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == Some(rows)))]
pub(super) fn row_count(rows: usize) -> Option<usize> {
    Some(rows)
}
