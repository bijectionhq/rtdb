//! The declarations that `stored_values.rs` reads: the value of a column, and the messages that carry it.
//!
//! `stored_values.rs` names every variant and every field of them, so it compiles against these declarations and the shipped
//! ones only while both have the same. prost makes the shipped messages from `outcome.proto`. A float is its bits here, which
//! is all that the file asks of it.

use vstd::prelude::*;

pub mod model {
    use super::*;
    use std::collections::BTreeMap;

    verus! {
    #[derive(Clone, Copy)]
    pub struct F64(pub u64);

    impl F64 {
        pub open spec fn word(self) -> u64 { self.0 }

        pub fn bits(self) -> (out: u64) ensures out == self.word() { self.0 }

        pub fn of_bits(bits: u64) -> (out: Self) ensures out.word() == bits { F64(bits) }
    }

    #[derive(Clone, Copy)]
    pub struct F32(pub u32);

    impl F32 {
        pub open spec fn word(self) -> u32 { self.0 }

        pub fn bits(self) -> (out: u32) ensures out == self.word() { self.0 }

        pub fn of_bits(bits: u32) -> (out: Self) ensures out.word() == bits { F32(bits) }
    }
    }

    pub enum Value {
        Null,
        Bool(bool),
        Int64(i64),
        Float64(F64),
        Utf8(String),
        Binary(Vec<u8>),
        Timestamp(i64),
        Id(Vec<u8>),
        Vector(Vec<F32>),
        Point { lon: F64, lat: F64 },
        List(Vec<Value>),
        Struct(BTreeMap<String, Value>),
        Decimal { scale: u8, unscaled: i128 },
        Geometry(Vec<u8>),
    }
}

/// `rtdb.tx`.
pub mod proto {
    #[derive(Clone, Copy)]
    pub struct Empty {}
    pub struct TypedValue { pub kind: Option<typed_value::Kind> }
    pub mod typed_value {
        use super::{Empty, TypedValue};
        pub struct Vector { pub components: Vec<u32> }
        #[derive(Clone, Copy)]
        pub struct Point { pub lon: Option<u64>, pub lat: Option<u64> }
        pub struct List { pub values: Vec<TypedValue> }
        pub struct Field { pub name: Option<String>, pub value: Option<TypedValue> }
        pub struct Struct { pub fields: Vec<Field> }
        pub struct Decimal { pub unscaled: Vec<u8>, pub scale: Option<u32> }
        pub enum Kind {
            Null(Empty),
            Bool(bool),
            Int64(i64),
            Float64(u64),
            Utf8(String),
            Binary(Vec<u8>),
            Timestamp(i64),
            Id(Vec<u8>),
            Vector(Vector),
            Point(Point),
            List(List),
            Struct(Struct),
            Decimal(Decimal),
            Geometry(Vec<u8>),
        }
    }
}
