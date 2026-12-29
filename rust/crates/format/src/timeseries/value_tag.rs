//! The byte a time series block stores for a column's value type, in its header and in each column header.
//!
//! `tag_of` writes it and `read_tag` reads it: every tag written is read back as its type, and every byte read as a
//! type is that type's tag, so a block names its column types exactly; any other byte is refused.
//! `verification/verus/ts_value_tag` mounts this file; there is no Lean rule (a wire code).

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Discriminant for a typed value column stored in a `TimeSeriesBlock`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum TimeSeriesValueType {
    Int64,
    Float64,
    Bytes,
    Utf8,
    Bool,
}

#[cfg(verus_keep_ghost)]
verus! {
    /// The byte each value type is stored as.
    pub open spec fn tag(value: TimeSeriesValueType) -> u8 {
        match value {
            TimeSeriesValueType::Int64 => 0,
            TimeSeriesValueType::Float64 => 1,
            TimeSeriesValueType::Bytes => 2,
            TimeSeriesValueType::Utf8 => 3,
            TimeSeriesValueType::Bool => 4,
        }
    }
}

/// The byte `value` is stored as.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == tag(*value)))]
pub fn tag_of(value: &TimeSeriesValueType) -> u8 {
    match value {
        TimeSeriesValueType::Int64 => 0,
        TimeSeriesValueType::Float64 => 1,
        TimeSeriesValueType::Bytes => 2,
        TimeSeriesValueType::Utf8 => 3,
        TimeSeriesValueType::Bool => 4,
    }
}

/// The value type stored as `byte`, or nothing for a byte no type is stored as.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        match out {
            Some(value) => tag(value) == byte,
            None => forall|value: TimeSeriesValueType| #[trigger] tag(value) != byte,
        },
        forall|value: TimeSeriesValueType| #[trigger] tag(value) == byte ==> out == Some(value),
))]
pub fn read_tag(byte: u8) -> Option<TimeSeriesValueType> {
    match byte {
        0 => Some(TimeSeriesValueType::Int64),
        1 => Some(TimeSeriesValueType::Float64),
        2 => Some(TimeSeriesValueType::Bytes),
        3 => Some(TimeSeriesValueType::Utf8),
        4 => Some(TimeSeriesValueType::Bool),
        _ => None,
    }
}
