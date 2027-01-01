#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::super::value_bytes::{
    BINARY, BOOL, DECIMAL, FLOAT64, GEOMETRY, ID, INT64, LIST, NULL, POINT, STRUCT, TIMESTAMP, UTF8, VECTOR,
};

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum Field { Null, Flag, Number(Number), Payload(Payload), Collection(Collection) }
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum Number { Integer, Float, Timestamp, Decimal, Point }
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum Payload { Text, Binary, Id, Geometry }
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum Collection { Vector, List, Struct }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match tag {
        0 => Some(Field::Null),
        1 => Some(Field::Flag),
        2 => Some(Field::Number(Number::Integer)),
        3 => Some(Field::Number(Number::Float)),
        4 => Some(Field::Number(Number::Timestamp)),
        5 => Some(Field::Number(Number::Decimal)),
        6 => Some(Field::Number(Number::Point)),
        7 => Some(Field::Payload(Payload::Text)),
        8 => Some(Field::Payload(Payload::Binary)),
        9 => Some(Field::Payload(Payload::Id)),
        10 => Some(Field::Payload(Payload::Geometry)),
        11 => Some(Field::Collection(Collection::Vector)),
        12 => Some(Field::Collection(Collection::List)),
        13 => Some(Field::Collection(Collection::Struct)),
        _ => None,
    },
))]
pub(super) fn field_kind(tag: u8) -> Option<Field> {
    match tag {
        NULL => Some(Field::Null),
        BOOL => Some(Field::Flag),
        INT64 => Some(Field::Number(Number::Integer)),
        FLOAT64 => Some(Field::Number(Number::Float)),
        TIMESTAMP => Some(Field::Number(Number::Timestamp)),
        DECIMAL => Some(Field::Number(Number::Decimal)),
        POINT => Some(Field::Number(Number::Point)),
        UTF8 => Some(Field::Payload(Payload::Text)),
        BINARY => Some(Field::Payload(Payload::Binary)),
        ID => Some(Field::Payload(Payload::Id)),
        GEOMETRY => Some(Field::Payload(Payload::Geometry)),
        VECTOR => Some(Field::Collection(Collection::Vector)),
        LIST => Some(Field::Collection(Collection::List)),
        STRUCT => Some(Field::Collection(Collection::Struct)),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if present { match decoded { Some(v) => Some(Some(v)), None => None } } else { Some(None) },
))]
pub(super) fn optional_field<T>(present: bool, decoded: Option<T>) -> Option<Option<T>> {
    match (present, decoded) {
        (false, _) => Some(None),
        (true, Some(v)) => Some(Some(v)),
        (true, None) => None,
    }
}
