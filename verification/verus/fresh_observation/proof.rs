#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/adapter-api/src/evidence/observation.rs"]
pub mod observation;

mod laws;

fn main() {}
