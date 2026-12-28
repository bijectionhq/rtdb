#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/truth.rs"]
pub mod truth;

#[path = "../../../rust/crates/storage-encoding/src/index_key/cut.rs"]
mod production;

fn main() {}
