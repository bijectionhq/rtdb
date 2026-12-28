#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
pub mod coord;

#[path = "../../../rust/crates/fold-persisted/src/durable_roots/birth_step.rs"]
mod birth_step;

mod laws;

fn main() {}
