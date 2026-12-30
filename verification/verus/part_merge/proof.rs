#![feature(proc_macro_hygiene)]

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/truth.rs"]
pub mod truth;

#[path = "../../../rust/crates/query/src/operators/part_merge.rs"]
pub mod part_merge;

fn main() {}
