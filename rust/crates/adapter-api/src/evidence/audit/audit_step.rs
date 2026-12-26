//! What the canonical bytes of a row say of its columns and times, and which numbers of a proof can stand.
//!
//! `verification/verus/w19_c03_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Whether a tree of `size` leaves can stand under a proof that takes `most`.
pub(super) open spec fn stands(size: int, most: int, empty_root: bool) -> bool {
    size <= most && (size == 0 ==> empty_root)
}

}

/// Whether a tree of `size` leaves can stand under a proof that takes `most` at the most. A tree without a leaf has one root,
/// and `empty_root` says that it is the one told.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> stands(size as int, most as int, empty_root)))]
pub(super) fn is_tree(size: u64, most: u64, empty_root: bool) -> bool {
    size <= most && (size != 0 || empty_root)
}

/// Whether a column that begins with the byte `first` is one of the system. Those begin with an underscore.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> first == Some(95u8)))]
pub(super) fn is_reserved(first: Option<u8>) -> bool {
    match first {
        Some(byte) => byte == 95,
        None => false,
    }
}

/// Whether the canonical bytes hold a column. A declared one without a value leaves no trace.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> reserved || null))]
pub(super) fn is_written(reserved: bool, null: bool) -> bool {
    !reserved && !null
}

/// System names are reserved only at the row boundary.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Scope {
    Column(Option<u8>),
    Member,
}

/// The typed and Arrow encoders count and emit the same admitted name and value together.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if null || scope == Scope::Column(Some(95u8)) {
        None
    } else {
        Some((name, value))
    },
))]
pub(super) fn named_field<T>(scope: Scope, name: &str, value: T, null: bool) -> Option<(&str, T)> {
    let reserved = match scope {
        Scope::Column(first) => is_reserved(first),
        Scope::Member => false,
    };
    if is_written(reserved, null) { Some((name, value)) } else { None }
}

/// When a row begins to hold. One that states no time holds from the first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        null ==> out == i64::MIN,
        !null ==> out == at,
))]
pub(super) fn begins_at(null: bool, at: i64) -> i64 {
    if null { i64::MIN } else { at }
}

/// The time at `at`, where one is stated.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> null,
        out matches Some(told) ==> told == at,
))]
pub(super) fn stated_time(null: bool, at: i64) -> Option<i64> {
    if null { None } else { Some(at) }
}

/// The number that a proof gives the answer or the row at `at`. One past the numbers of the wire has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> at as int > u32::MAX as int,
        out matches Some(number) ==> number as int == at as int,
))]
pub(super) fn wire_number(at: usize) -> Option<u32> {
    if at <= u32::MAX as usize { Some(at as u32) } else { None }
}

/// The scale of a decimal as the canonical bytes write it. They have none below zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> scale < 0,
        out matches Some(written) ==> written as int == scale as int,
))]
pub(super) fn written_scale(scale: i8) -> Option<u8> {
    if scale >= 0 { Some(scale as u8) } else { None }
}
