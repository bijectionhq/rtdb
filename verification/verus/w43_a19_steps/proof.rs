#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/lang/src/scalar_id.rs"]
mod scalar_id;
#[path = "../../../rust/crates/typed-model/src/query/tuple_expr/kind.rs"]
mod kind;

// The classifier inspects only the variants of rtdb_typed_model::model::Value.
// Float bits and the opaque struct payload stand in for fields it never reads.
mod model {
    use vstd::prelude::*;

    verus! {
    pub enum Value {
        Null,
        Bool(bool),
        Int64(i64),
        Float64(u64),
        Utf8(String),
        Binary(Vec<u8>),
        Timestamp(i64),
        Id(Vec<u8>),
        Vector(Vec<u32>),
        Point { lon: u64, lat: u64 },
        List(Vec<Value>),
        Struct(u64),
        Decimal { scale: u8, unscaled: i128 },
        Geometry(Vec<u8>),
    }
    }
}

#[path = "../../../rust/crates/lang/src/functions/spatial/spatial_w43_step.rs"]
mod spatial_w43_step;
#[path = "../../../rust/crates/typed-model/src/query/query_w43_step.rs"]
mod query_w43_step;
#[path = "../../../rust/crates/typed-model/src/query/tuple_expr/tuple_expr_w43_step.rs"]
mod tuple_expr_w43_step;

mod laws;

fn main() {}
