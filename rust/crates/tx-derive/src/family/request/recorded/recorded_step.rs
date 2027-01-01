//! What the parts of a recorded submission say of each other. A record whose parts disagree does not open.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A withheld arm has only its digest. Blinding belongs to retained operations.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (primary == !kept && (blinded ==> kept)),
))]
pub(super) fn arm_fields(kept: bool, primary: bool, blinded: bool) -> bool {
    if kept { !primary } else { primary && !blinded }
}

/// Whether a publication's intent stands beside the manifest that it is for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (intent ==> manifest)))]
pub(super) fn intent_stands(intent: bool, manifest: bool) -> bool {
    manifest || !intent
}

/// Keep the premises commitment and only the digest of a withheld arm.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == premises,
    out.1 == (if kept { None } else { Some(primary) }),
))]
pub(super) fn precomputed_fields<D>(kept: bool, premises: Option<D>, primary: D) -> (Option<D>, Option<D>) {
    if kept { (premises, None) } else { (premises, Some(primary)) }
}

/// What belongs to the kept arm is kept with it alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    kept ==> out == part,
    !kept ==> out is None,
))]
pub(super) fn kept_part<T>(kept: bool, part: Option<T>) -> Option<T> {
    if kept { part } else { None }
}

/// A submessage that could not be written whole leaves exactly the bytes before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    complete ==> out == end,
    !complete ==> out == start,
))]
pub(super) fn written_end(start: usize, end: usize, complete: bool) -> usize {
    if complete { end } else { start }
}

#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum TypedValueKind {
    Null, Bool, Int64, Float64, Utf8, Binary, Timestamp, Id, Vector, Point, List, Struct, Decimal, Geometry,
}

/// Canonical protobuf field number for each TypedValue variant; Null is field 1 (length-delimited tag byte 10).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        1u32 <= out && out <= 14u32,
        kind is Null <==> (out == 1u32 && ((out << 3u32) | 2u32) == 10u32),
        kind is Bool <==> out == 2u32,
        kind is Int64 <==> out == 3u32,
        kind is Float64 <==> out == 4u32,
        kind is Utf8 <==> out == 5u32,
        kind is Binary <==> out == 6u32,
        kind is Timestamp <==> out == 7u32,
        kind is Id <==> out == 8u32,
        kind is Vector <==> out == 9u32,
        kind is Point <==> out == 10u32,
        kind is List <==> out == 11u32,
        kind is Struct <==> out == 12u32,
        kind is Decimal <==> out == 13u32,
        kind is Geometry <==> out == 14u32,
))]
pub(super) fn typed_value_field(kind: TypedValueKind) -> u32 {
    #[cfg(verus_keep_ghost)]
    proof! { assert(((1u32 << 3u32) | 2u32) == 10u32) by(bit_vector); }
    match kind {
        TypedValueKind::Null => 1,
        TypedValueKind::Bool => 2,
        TypedValueKind::Int64 => 3,
        TypedValueKind::Float64 => 4,
        TypedValueKind::Utf8 => 5,
        TypedValueKind::Binary => 6,
        TypedValueKind::Timestamp => 7,
        TypedValueKind::Id => 8,
        TypedValueKind::Vector => 9,
        TypedValueKind::Point => 10,
        TypedValueKind::List => 11,
        TypedValueKind::Struct => 12,
        TypedValueKind::Decimal => 13,
        TypedValueKind::Geometry => 14,
    }
}

#[cfg(test)]
#[test]
fn an_incomplete_submessage_leaves_only_the_bytes_before_it() {
    assert_eq!(written_end(5, 12, false), 5);
    assert_eq!(written_end(5, 12, true), 12);
}
