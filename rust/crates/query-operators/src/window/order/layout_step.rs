//! Physical layout of a window key without an Arrow extension name.

use rtdb_plan::WindowKeyLayout as K;
use rtdb_storage_encoding::{column_type::{ColumnKind as C, TimeUnit as Unit}, logical::TimeUnit};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match kind {
        C::Null => Some(K::Null),
        C::Boolean => Some(K::Bool),
        C::Int8 => Some(K::I8),
        C::Int16 => Some(K::I16),
        C::Int32 => Some(K::I32),
        C::Int64 => Some(K::I64),
        C::Float32 => Some(K::F32),
        C::Float64 => Some(K::F64),
        C::Utf8 => Some(K::Utf8),
        C::Timestamp { unit, zoned } => Some(K::Timestamp(match unit {
            Unit::Second => TimeUnit::Second,
            Unit::Millisecond => TimeUnit::Millisecond,
            Unit::Microsecond => TimeUnit::Microsecond,
            Unit::Nanosecond => TimeUnit::Nanosecond,
        }, zoned)),
        _ => None,
    },
))]
pub(super) fn arrow_step(kind: C) -> Option<K> {
    Some(match kind {
        C::Null => K::Null,
        C::Int8 => K::I8,
        C::Int16 => K::I16,
        C::Int32 => K::I32,
        C::Int64 => K::I64,
        C::Float32 => K::F32,
        C::Float64 => K::F64,
        C::Boolean => K::Bool,
        C::Utf8 => K::Utf8,
        C::Timestamp { unit, zoned } => K::Timestamp(match unit {
            Unit::Second => TimeUnit::Second,
            Unit::Millisecond => TimeUnit::Millisecond,
            Unit::Microsecond => TimeUnit::Microsecond,
            Unit::Nanosecond => TimeUnit::Nanosecond,
        }, zoned),
        _ => return None,
    })
}
