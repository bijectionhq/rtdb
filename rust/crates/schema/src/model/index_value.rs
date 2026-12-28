//! What an index reads of a typed value, and what an ordered index holds of it.

#![allow(unexpected_cfgs)]

#[cfg(all(verus_keep_ghost, typed_area))]
use rtdb_storage_encoding::index_key::{Key, key_with};
use rtdb_storage_encoding::index_key::{FieldValue, Scalar};
#[cfg(all(verus_keep_ghost, typed_area))]
use vstd::{prelude::*, utf8::encode_utf8};

use crate::model::{Value, plain_components};

/// The projections of a typed value used by an index.
pub trait IndexValue {
    fn field(&self) -> FieldValue<'_>;
    fn ordered_scalar(&self) -> Option<Scalar<'_>>;
}

#[cfg(all(verus_keep_ghost, typed_area))]
verus! {
/// The key of `value`, and `None` where no ordered index holds it. A float is its order word.
pub open spec fn value_key(value: Value) -> Option<Key> {
    match value {
        Value::Null => Some(Key::Null),
        Value::Bool(flag) => Some(Key::Bool(flag)),
        Value::Int64(number) => Some(Key::Int64(number)),
        Value::Float64(float) => Some(Key::Float64(float.word())),
        Value::Utf8(text) => Some(Key::Utf8(encode_utf8(text@))),
        Value::Binary(bytes) => Some(Key::Binary(bytes@)),
        Value::Timestamp(micros) => Some(Key::Timestamp(micros)),
        Value::Id(bytes) => Some(Key::Id(bytes@)),
        _ => None,
    }
}

/// The order word of a float, and 0 for every other value, whose key reads none.
pub open spec fn float_word(value: Value) -> u64 {
    match value {
        Value::Float64(float) => float.word(),
        _ => 0,
    }
}
}

#[cfg_attr(all(verus_keep_ghost, typed_area), verus_verify)]
impl IndexValue for Value {
    /// The value as an index reads it from a row ([`FieldValue`]).
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures
        key_with(out, float_word(*self)) == value_key(*self),
        *self matches Value::Float64(float) ==> out == FieldValue::Float64(float.held()),
        *self matches Value::Decimal { unscaled, .. } ==> out == FieldValue::Decimal(unscaled),
    ))]
    fn field(&self) -> FieldValue<'_> {
        match self {
            Self::Null => FieldValue::Null,
            Self::Bool(flag) => FieldValue::Bool(*flag),
            Self::Int64(number) => FieldValue::Int64(*number),
            Self::Float64(float) => FieldValue::Float64(float.get()),
            Self::Decimal { unscaled, .. } => FieldValue::Decimal(*unscaled),
            Self::Utf8(text) => FieldValue::Utf8(text.as_str()),
            Self::Binary(bytes) => FieldValue::Binary(bytes.as_slice()),
            Self::Timestamp(micros) => FieldValue::Timestamp(*micros),
            Self::Id(bytes) => FieldValue::Id(bytes.as_slice()),
            Self::Vector(components) => FieldValue::Vector(plain_components(components.as_slice())),
            Self::List(_) | Self::Struct(_) => FieldValue::Composite,
            Self::Point { lon, lat } => FieldValue::Point { lon: lon.get(), lat: lat.get() },
            Self::Geometry(wkb) => FieldValue::Geometry(wkb.as_slice()),
        }
    }

    /// What an ordered index holds of this value, and `None` where it holds none.
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures
        out matches Some(scalar) ==> value_key(*self) == Some(rtdb_storage_encoding::index_key::key(scalar)),
        out is None ==> value_key(*self) is None,
    ))]
    fn ordered_scalar(&self) -> Option<Scalar<'_>> {
        match self {
            Self::Null => Some(Scalar::Null),
            Self::Bool(flag) => Some(Scalar::Bool(*flag)),
            Self::Int64(number) => Some(Scalar::Int64(*number)),
            Self::Float64(float) => Some(Scalar::Float64(float.order_key())),
            Self::Utf8(text) => Some(Scalar::Utf8(text.as_str().as_bytes())),
            Self::Binary(bytes) => Some(Scalar::Binary(bytes.as_slice())),
            Self::Timestamp(micros) => Some(Scalar::Timestamp(*micros)),
            Self::Id(bytes) => Some(Scalar::Id(bytes.as_slice())),
            Self::Vector(_) | Self::Point { .. } | Self::List(_) | Self::Struct(_) | Self::Decimal { .. } | Self::Geometry(_) => None,
        }
    }
}
