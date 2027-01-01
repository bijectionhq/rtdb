//! Decoder selection for physical cells of a stored row.
use rtdb_schema::model::{ColumnType, FieldType};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum Fixed { Bool, Int64, Float64, Timestamp }

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum Bytes { Utf8, Binary, Id, Geometry }

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum Nested<'a> {
    Vector,
    Point,
    List(&'a ColumnType),
    Struct(&'a Vec<FieldType>),
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum Layout<'a> { Fixed(Fixed), Bytes(Bytes), Decimal, Nested(Nested<'a>) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match *ty {
        ColumnType::Bool => out == Layout::Fixed(Fixed::Bool),
        ColumnType::Int64 => out == Layout::Fixed(Fixed::Int64),
        ColumnType::Float64 => out == Layout::Fixed(Fixed::Float64),
        ColumnType::Timestamp => out == Layout::Fixed(Fixed::Timestamp),
        ColumnType::Utf8 => out == Layout::Bytes(Bytes::Utf8),
        ColumnType::Binary => out == Layout::Bytes(Bytes::Binary),
        ColumnType::Id => out == Layout::Bytes(Bytes::Id),
        ColumnType::Geometry => out == Layout::Bytes(Bytes::Geometry),
        ColumnType::Decimal { .. } => out == Layout::Decimal,
        ColumnType::Vector { .. } => out == Layout::Nested(Nested::Vector),
        ColumnType::Point => out == Layout::Nested(Nested::Point),
        ColumnType::List(item) => out matches Layout::Nested(Nested::List(element)) && *element == *item,
        ColumnType::Struct(fields) => out matches Layout::Nested(Nested::Struct(held)) && *held == fields,
    },
))]
pub(super) fn layout(ty: &ColumnType) -> Layout<'_> {
    match ty {
        ColumnType::Bool => Layout::Fixed(Fixed::Bool),
        ColumnType::Int64 => Layout::Fixed(Fixed::Int64),
        ColumnType::Float64 => Layout::Fixed(Fixed::Float64),
        ColumnType::Timestamp => Layout::Fixed(Fixed::Timestamp),
        ColumnType::Utf8 => Layout::Bytes(Bytes::Utf8),
        ColumnType::Binary => Layout::Bytes(Bytes::Binary),
        ColumnType::Id => Layout::Bytes(Bytes::Id),
        ColumnType::Geometry => Layout::Bytes(Bytes::Geometry),
        ColumnType::Decimal { .. } => Layout::Decimal,
        ColumnType::Vector { .. } => Layout::Nested(Nested::Vector),
        ColumnType::Point => Layout::Nested(Nested::Point),
        ColumnType::List(item) => Layout::Nested(Nested::List(&**item)),
        ColumnType::Struct(fields) => Layout::Nested(Nested::Struct(fields)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (*ty == ColumnType::Bool || *ty == ColumnType::Int64 || *ty == ColumnType::Float64
        || *ty == ColumnType::Timestamp || *ty == ColumnType::Utf8 || *ty == ColumnType::Binary || *ty == ColumnType::Id),
))]
pub(super) fn plain_column(ty: &ColumnType) -> bool {
    match layout(ty) {
        Layout::Fixed(_) | Layout::Bytes(Bytes::Utf8 | Bytes::Binary | Bytes::Id) => true,
        Layout::Bytes(Bytes::Geometry) | Layout::Decimal | Layout::Nested(_) => false,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn binary_storage_does_not_make_geometry_plain() {
    assert!(matches!(layout(&ColumnType::Id), Layout::Bytes(Bytes::Id)));
    assert!(plain_column(&ColumnType::Id));
    assert!(!plain_column(&ColumnType::Geometry));
    assert!(!plain_column(&ColumnType::List(Box::new(ColumnType::Bool))));
}
