#![feature(proc_macro_hygiene)]
#![allow(dead_code)]

extern crate self as rtdb_typed_model;

// Only the variant is observed. Uninspected payloads and unrecognised shapes are opaque.
pub mod submit {
    pub enum Mutation { Fence(u64), Other(u64) }
}
pub mod changes {
    pub enum ChangeAction { InstantSeries(u64), Put(u64), Touched, Delete, Erased, ErasedAddress, Schema }
}
pub mod query {
    pub enum Shape {
        Rows { payload: u64 }, PrimaryRows { payload: u64 }, Text { payload: u64 },
        Spatial { payload: u64 }, Vector { payload: u64 }, Fuse { payload: u64 }, Other(u64),
    }
}
pub enum ReadAnswer { Rows(u64), Ranked(u64), Nearest(u64), Fused(u64), Other(u64) }

#[path = "../../../rust/crates/conformance/src/checks.rs"]
mod checks;

fn main() {}
