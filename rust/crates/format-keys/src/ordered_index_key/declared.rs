//! The comparison family of a stored SQL scalar.

use super::family::Family;
use rtdb_storage_encoding::logical::{ScalarType as S, TimeUnit};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A local time is not an instant, and this key format carries only microseconds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (zoned && unit == TimeUnit::Microsecond),
))]
pub(super) fn instant(unit: TimeUnit, zoned: bool) -> bool {
    zoned && matches!(unit, TimeUnit::Microsecond)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match *scalar {
    S::Bool => Some(Family::Bool),
    S::I8 | S::I16 | S::I32 | S::I64 | S::U8 | S::U16 | S::U32 | S::U64 => Some(Family::Integer),
    S::F32 | S::F64 => Some(Family::Float),
    S::Utf8 => Some(Family::Text),
    S::Binary => Some(Family::Binary),
    S::Uuid => Some(Family::Uuid),
    S::DateDay | S::DateMilli => Some(Family::Day),
    S::Timestamp { unit: TimeUnit::Microsecond, timezone: Some(_) } => Some(Family::InstantMicros),
    _ => None,
}))]
pub(super) fn comparison(scalar: &S) -> Option<Family> {
    Some(match scalar {
        S::Bool => Family::Bool,
        S::I8 | S::I16 | S::I32 | S::I64 | S::U8 | S::U16 | S::U32 | S::U64 => Family::Integer,
        S::F32 | S::F64 => Family::Float,
        S::Utf8 => Family::Text,
        S::Binary => Family::Binary,
        S::Uuid => Family::Uuid,
        S::DateDay | S::DateMilli => Family::Day,
        S::Timestamp { unit, timezone } => {
            if !instant(*unit, timezone.is_some()) { return None; }
            Family::InstantMicros
        }
        _ => return None,
    })
}
