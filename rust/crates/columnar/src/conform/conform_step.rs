//! Which columns a declared page shares, adapts or refuses, and the bytes that this takes at most.
//!
//! `verification/verus/w19_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A whole number as a scalar stores it.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Whole {
    pub signed: bool,
    pub bits: u8,
}

#[cfg(verus_keep_ghost)]
verus! {

/// `bytes`, where memory can address them.
pub open spec fn addressed(bytes: int) -> Option<usize> {
    if bytes <= usize::MAX { Some(bytes as usize) } else { None }
}

/// A signed column holds the bits of an unsigned one of its width.
pub open spec fn holds_bits(declared: Whole, stored: Whole) -> bool {
    !declared.signed && stored.signed && declared.bits == stored.bits
}

}

/// Whether a leaf keeps its layout. `stored` and `source` say whether the array and its field have the declared type.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (stored && source && !nested && !encoded),
))]
pub(super) fn keeps_leaf(stored: bool, source: bool, nested: bool, encoded: bool) -> bool {
    stored && source && !nested && !encoded
}

/// Whether the field of a kept leaf may hold NULL.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!source && !declared)))]
pub(super) fn may_be_null(source: bool, declared: bool) -> bool {
    source || declared
}

/// Whether a page lacks a field that has to have a value.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (present || nullable)))]
pub(super) fn lacks_required(present: bool, nullable: bool) -> bool {
    !present && !nullable
}

/// Whether a type takes a source without a change: they are equal, or the source has no value.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!same && !bottom)))]
pub(super) fn takes_as_is(same: bool, bottom: bool) -> bool {
    same || bottom
}

/// Whether a type has no place for NULL: a union that declares no leg for it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (union && !nullable)))]
pub(super) fn refuses_null(union: bool, nullable: bool) -> bool {
    union && !nullable
}

/// Whether a declared scalar is stored in the signed scalar of its width.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (declared matches Some(whole) && stored matches Some(held) && holds_bits(whole, held)),
))]
pub(super) fn stores_signed(declared: Option<Whole>, stored: Option<Whole>) -> bool {
    match (declared, stored) {
        (Some(declared), Some(stored)) => !declared.signed && stored.signed && declared.bits == stored.bits,
        (Some(_), None) => false,
        (None, _) => false,
    }
}

/// The bytes for the copies of one field of `size` bytes that a relayout makes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == addressed(size * 8)))]
pub(super) fn field_copies(size: usize) -> Option<usize> {
    if size <= usize::MAX / 8 { Some(size * 8) } else { None }
}

/// The bytes for a schema whose metadata takes `metadata`, before its fields.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == addressed(8192 + metadata * 64)))]
pub(super) fn schema_base(metadata: usize) -> Option<usize> {
    if metadata <= (usize::MAX - 8192) / 64 { Some(8192 + metadata * 64) } else { None }
}

/// The bytes for a schema after one more field of `size` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == addressed(held + size * 4)))]
pub(super) fn with_field(held: usize, size: usize) -> Option<usize> {
    if size <= (usize::MAX - held) / 4 { Some(held + size * 4) } else { None }
}

/// The bytes for metadata after one more pair.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == addressed(held + key + value)))]
pub(super) fn with_pair(held: usize, key: usize, value: usize) -> Option<usize> {
    if key <= usize::MAX - held && value <= usize::MAX - held - key { Some(held + key + value) } else { None }
}

/// The bytes for a page of `columns` columns, each kept in `each` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == addressed(512 + columns * each)))]
pub(super) fn page_bytes(columns: usize, each: usize) -> Option<usize> {
    match columns.checked_mul(each) {
        Some(held) => if held <= usize::MAX - 512 { Some(512 + held) } else { None },
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> match (wanted, given) {
        (Some(left), Some(right)) => left@ == right@,
        _ => false,
    },
))]
pub(super) fn declared_name_matches(wanted: Option<&str>, given: Option<&str>) -> bool {
    match (wanted, given) {
        (Some(left), Some(right)) => left == right,
        _ => false,
    }
}
