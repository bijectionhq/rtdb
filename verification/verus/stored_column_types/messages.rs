//! The declarations that `column_types.rs` reads: the type of a column, and the messages that carry it.
//!
//! `column_types.rs` names every variant and every field of them, so it compiles against these declarations and the shipped
//! ones only while both have the same. prost makes the shipped messages from `outcome.proto`, and boxes the one that holds
//! itself.

pub mod model {
    pub enum ColumnType {
        Bool,
        Int64,
        Float64,
        Utf8,
        Binary,
        Timestamp,
        Id,
        Vector { dims: u16 },
        Point,
        List(Box<ColumnType>),
        Struct(Vec<FieldType>),
        Decimal { precision: u8, scale: u8 },
        Geometry,
    }
    pub struct FieldType { pub name: String, pub ty: ColumnType, pub nullable: bool }
}

/// `rtdb.tx`.
pub mod proto {
    #[derive(Clone, Copy)]
    pub struct Empty {}
    pub struct TypedColumnType { pub kind: Option<typed_column_type::Kind> }
    pub struct TypedFieldType { pub name: Option<String>, pub column_type: Option<TypedColumnType>, pub nullable: Option<bool> }
    pub mod typed_column_type {
        use super::{Empty, TypedColumnType, TypedFieldType};
        pub struct Fields { pub fields: Vec<TypedFieldType> }
        #[derive(Clone, Copy)]
        pub struct Decimal { pub precision: u32, pub scale: Option<u32> }
        pub enum Kind {
            Bool(Empty),
            Int64(Empty),
            Float64(Empty),
            Utf8(Empty),
            Binary(Empty),
            Timestamp(Empty),
            Id(Empty),
            VectorDims(u32),
            Point(Empty),
            List(Box<TypedColumnType>),
            Struct(Fields),
            Decimal(Decimal),
            Geometry(Empty),
        }
    }
}
