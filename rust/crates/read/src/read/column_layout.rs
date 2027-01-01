//! The physical families shared by Arrow schema construction, encoding and decoding.
use rtdb_schema::model::{ColumnType, FieldType};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum Primitive { Bool, Int64, Float64, Timestamp }

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum Bytes { Text, Binary, Id, Geometry }

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum Complex<'a> {
    Vector(u16),
    Point,
    List(&'a ColumnType),
    Struct(&'a Vec<FieldType>),
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum Layout<'a> {
    Primitive(Primitive),
    Bytes(Bytes),
    Decimal(u8, u8),
    Complex(Complex<'a>),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match *ty {
        ColumnType::Bool => out == Layout::Primitive(Primitive::Bool),
        ColumnType::Int64 => out == Layout::Primitive(Primitive::Int64),
        ColumnType::Float64 => out == Layout::Primitive(Primitive::Float64),
        ColumnType::Timestamp => out == Layout::Primitive(Primitive::Timestamp),
        ColumnType::Utf8 => out == Layout::Bytes(Bytes::Text),
        ColumnType::Binary => out == Layout::Bytes(Bytes::Binary),
        ColumnType::Id => out == Layout::Bytes(Bytes::Id),
        ColumnType::Geometry => out == Layout::Bytes(Bytes::Geometry),
        ColumnType::Decimal { precision, scale } => out == Layout::Decimal(precision, scale),
        ColumnType::Vector { dims } => out == Layout::Complex(Complex::Vector(dims)),
        ColumnType::Point => out == Layout::Complex(Complex::Point),
        ColumnType::List(element) => out matches Layout::Complex(Complex::List(item)) && *item == *element,
        ColumnType::Struct(fields) => out matches Layout::Complex(Complex::Struct(held)) && *held == fields,
    },
))]
pub(super) fn layout(ty: &ColumnType) -> Layout<'_> {
    match ty {
        ColumnType::Bool => Layout::Primitive(Primitive::Bool),
        ColumnType::Int64 => Layout::Primitive(Primitive::Int64),
        ColumnType::Float64 => Layout::Primitive(Primitive::Float64),
        ColumnType::Timestamp => Layout::Primitive(Primitive::Timestamp),
        ColumnType::Utf8 => Layout::Bytes(Bytes::Text),
        ColumnType::Binary => Layout::Bytes(Bytes::Binary),
        ColumnType::Id => Layout::Bytes(Bytes::Id),
        ColumnType::Geometry => Layout::Bytes(Bytes::Geometry),
        ColumnType::Decimal { precision, scale } => Layout::Decimal(*precision, *scale),
        ColumnType::Vector { dims } => Layout::Complex(Complex::Vector(*dims)),
        ColumnType::Point => Layout::Complex(Complex::Point),
        ColumnType::List(element) => Layout::Complex(Complex::List(&**element)),
        ColumnType::Struct(fields) => Layout::Complex(Complex::Struct(fields)),
    }
}
