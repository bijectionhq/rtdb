//! The comparison domain of a typed value depends only on its variant.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use super::kind::Kind;
use crate::model::Value;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn domain(value: Value) -> Kind {
    match value {
        Value::Null => Kind::Null,
        Value::Bool(_) => Kind::Bool,
        Value::Int64(_) => Kind::Exact,
        Value::Decimal { .. } => Kind::Exact,
        Value::Float64(_) => Kind::Float,
        Value::Utf8(_) => Kind::Utf8,
        Value::Binary(_) => Kind::Binary,
        Value::Timestamp(_) => Kind::Timestamp,
        Value::Id(_) => Kind::Id,
        Value::Vector(_) | Value::Point { .. } | Value::List(_) | Value::Struct(_) | Value::Geometry(_) => Kind::Open,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == domain(*value)))]
pub(super) fn value_kind(value: &Value) -> Kind {
    match value {
        Value::Null => Kind::Null,
        Value::Bool(_) => Kind::Bool,
        Value::Int64(_) | Value::Decimal { .. } => Kind::Exact,
        Value::Float64(_) => Kind::Float,
        Value::Utf8(_) => Kind::Utf8,
        Value::Binary(_) => Kind::Binary,
        Value::Timestamp(_) => Kind::Timestamp,
        Value::Id(_) => Kind::Id,
        Value::Vector(_) | Value::Point { .. } | Value::List(_) | Value::Struct(_) | Value::Geometry(_) => Kind::Open,
    }
}
