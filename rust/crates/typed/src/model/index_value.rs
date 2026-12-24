//! What an ordered index holds of a typed value.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use rtdb_value::index_key::field::Key;
use rtdb_value::index_key::Scalar;
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, utf8::encode_utf8};

use crate::model::Value;

#[cfg(verus_keep_ghost)]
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

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Value {
    /// What an ordered index holds of this value, and `None` where it holds none.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Some(scalar) ==> value_key(*self) == Some(rtdb_value::index_key::field::key(scalar)),
        out is None ==> value_key(*self) is None,
    ))]
    pub(crate) fn ordered_scalar(&self) -> Option<Scalar<'_>> {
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
