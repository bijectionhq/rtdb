#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/storage-encoding/src/budget/limits.rs"]
pub mod budget;
#[path = "../../../rust/crates/budget/src/traffic_lane/lanes.rs"]
mod lanes;

mod laws;

fn main() {}
