#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/limbs.rs"]
mod limbs;
#[path = "../../../rust/crates/storage-encoding/src/exact_sum/product.rs"]
mod product;
#[path = "../../../rust/crates/typed-memory/src/durable/local/family/manifest/tree_step.rs"]
mod tree_step;
#[path = "../../../rust/crates/fold-persisted/src/head/sketches_step.rs"]
mod sketches_step;
#[path = "../../../rust/crates/fold-persisted/src/history/retention_step.rs"]
mod retention_step;

mod laws;

fn main() {}
