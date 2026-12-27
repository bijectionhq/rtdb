//! The tag and payload written for each typed value in a canonical audit row.

use rtdb_typed_model::model::{F32, F64, Value};
use std::collections::BTreeMap;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Fixed<'a> {
    Null,
    Bool(bool),
    Int(i64),
    Float(&'a F64),
    Decimal(u8, i128),
    Time(i64),
    Point(&'a F64, &'a F64),
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Part<'a> {
    Fixed(Fixed<'a>),
    Text(&'a String),
    Binary(&'a Vec<u8>),
    Vector(&'a Vec<F32>),
    List(&'a Vec<Value>),
    Struct(&'a BTreeMap<String, Value>),
}

/// The canonical row format shares one byte representation for ids, geometry and binary.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match value {
        Value::Null => Part::Fixed(Fixed::Null),
        Value::Bool(v) => Part::Fixed(Fixed::Bool(*v)),
        Value::Int64(v) => Part::Fixed(Fixed::Int(*v)),
        Value::Float64(v) => Part::Fixed(Fixed::Float(v)),
        Value::Decimal { scale, unscaled } => Part::Fixed(Fixed::Decimal(*scale, *unscaled)),
        Value::Timestamp(v) => Part::Fixed(Fixed::Time(*v)),
        Value::Point { lon, lat } => Part::Fixed(Fixed::Point(lon, lat)),
        Value::Utf8(v) => Part::Text(v),
        Value::Binary(v) => Part::Binary(v),
        Value::Geometry(v) => Part::Binary(v),
        Value::Id(v) => Part::Binary(v),
        Value::Vector(v) => Part::Vector(v),
        Value::List(v) => Part::List(v),
        Value::Struct(v) => Part::Struct(v),
    },
))]
pub(super) fn project(value: &Value) -> Part<'_> {
    Part::Fixed(match value {
        Value::Null => Fixed::Null,
        Value::Bool(v) => Fixed::Bool(*v),
        Value::Int64(v) => Fixed::Int(*v),
        Value::Float64(v) => Fixed::Float(v),
        Value::Decimal { scale, unscaled } => Fixed::Decimal(*scale, *unscaled),
        Value::Timestamp(v) => Fixed::Time(*v),
        Value::Point { lon, lat } => Fixed::Point(lon, lat),
        Value::Utf8(v) => return Part::Text(v),
        Value::Binary(v) | Value::Id(v) | Value::Geometry(v) => return Part::Binary(v),
        Value::Vector(v) => return Part::Vector(v),
        Value::List(v) => return Part::List(v),
        Value::Struct(v) => return Part::Struct(v),
    })
}
