#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/storage-encoding/src/keyed.rs"]
pub mod keyed;
mod laws;

fn main() {}
