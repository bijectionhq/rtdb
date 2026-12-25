#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/truth.rs"]
pub mod truth;
#[path = "../../../rust/crates/value/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/value/src/index_key/bound.rs"]
pub mod bound;
pub mod index_key { pub use crate::bound::*; }
#[path = "../../../rust/crates/value/src/algebra/heap.rs"]
pub mod algebra_heap;
pub mod algebra { pub use crate::algebra_heap as heap; }

#[path = "../../../rust/crates/typed/src/ordered_merge/selection.rs"]
pub mod selection;
#[path = "../../../rust/crates/typed/src/ordered_merge/page.rs"]
pub mod page;
#[path = "../../../rust/crates/typed/src/ordered_merge/position.rs"]
pub mod position;
#[path = "../../../rust/crates/typed/src/ordered_merge/keyset.rs"]
pub mod keyset;
pub mod ordered_merge { pub use crate::{keyset, page, position}; }

#[path = "../../../rust/crates/typed/src/seek/term.rs"]
pub mod term;

pub mod seek { pub use crate::term; }

pub mod leaf;
use leaf::alike;

#[path = "../../../rust/crates/typed/src/query/tuple_expr/value_order.rs"]
pub mod value_order;

pub mod kernels;

/// The declarations that `meaning.rs` reads. Its matches name every filter, so they compile against this declaration and
/// the crate's. Only the parts that it hands to `leaf` have another carrier here.
pub mod filter {
    use vstd::prelude::*;
    use crate::model::Value;

    verus! {
    #[derive(Clone, Copy)]
    pub enum Compare { Eq, Ne, Lt, Le, Gt, Ge }
    pub enum Column { Id, Units, ValidFrom, ValidTo, Expires, Field(u64) }
    pub struct OrderKey { pub column: Column, pub descending: bool }
    pub struct Keyset(pub Vec<Value>);
    pub enum KeysetSide { After, Through }
    pub struct IndexedMembership(pub u64);
    pub struct PlaceSetUnion(pub u64);
    pub enum Filter {
        Compare { column: Column, op: Compare, value: Value },
        In { column: Column, values: Vec<Value> },
        Prefix { column: Column, prefix: Value },
        IsNull(Column),
        Contains { column: Column, value: Value },
        Keyset { order: Vec<OrderKey>, key: Keyset, side: KeysetSide },
        And(Vec<Filter>),
        Or(Vec<Filter>),
        Not(Box<Filter>),
        PlaceSet { membership: IndexedMembership, residual: Option<Box<Filter>> },
        PlaceSetUnion { union: PlaceSetUnion, residual: Option<Box<Filter>> },
    }
    }
}

pub mod model {
    use vstd::prelude::*;

    verus! {
    /// The number that a variant holds stands for a payload that no proof reads.
    pub enum Value {
        Null,
        Bool(bool),
        Int64(i64),
        Float64(u64),
        Decimal { scale: u8, unscaled: i128 },
        Utf8(u64),
        Binary(u64),
        Timestamp(i64),
        Id(Vec<u8>),
        Vector(u64),
        List(Vec<Value>),
        Struct(u64),
        Point { at: u64 },
        Geometry(u64),
    }
    }
}

#[path = "../../../rust/crates/typed/src/filter/kind.rs"]
pub mod kind;

#[path = "../../../rust/crates/typed/src/filter/meaning.rs"]
pub mod meaning;

#[path = "../../../rust/crates/typed/src/filter/mask.rs"]
pub mod mask;

pub mod expiry;

fn main() {}
