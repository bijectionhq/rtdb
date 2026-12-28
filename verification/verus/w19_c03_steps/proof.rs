#![feature(proc_macro_hygiene)]

extern crate self as rtdb_schema;

extern crate self as rtdb_typed_model;

// The projector borrows floats without inspecting them. Their bits distinguish every payload.
pub mod model {
    use std::collections::BTreeMap;
    use vstd::prelude::*;

    verus! {
    pub struct F64(pub u64);
    pub struct F32(pub u32);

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
}

#[path = "../../../rust/crates/adapter-api/src/evidence/audit/value_step.rs"]
mod value_step;
#[path = "../../../rust/crates/adapter-api/src/evidence/audit/audit_step.rs"]
mod audit_step;
#[path = "../../../rust/crates/fold-persisted/src/sections/catalog/catalog_step.rs"]
mod catalog_step;
#[path = "../../../rust/crates/erasure/src/passes/erasure/patch/patch_step.rs"]
mod patch_step;
#[path = "../../../rust/crates/gc/src/checkpoint_step.rs"]
mod checkpoint_step;
#[path = "../../../rust/crates/adapter-feeds/src/feeds/adapter_read/plan_page_step.rs"]
mod plan_page_step;

#[path = "../../../rust/crates/storage-encoding/src/keyed_step.rs"]
mod keyed_step;

mod laws;

fn main() {}
