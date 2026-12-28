#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/storage-encoding/src/period_relation.rs"]
mod production;
mod laws;

fn main() {}
