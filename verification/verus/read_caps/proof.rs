#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
pub mod coord;

#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;

#[path = "../../../rust/crates/fold-persisted/src/snapshot/read_caps.rs"]
mod read_caps;

#[path = "../../../rust/crates/fold-persisted/src/read/floor_step.rs"]
mod floor_step;

#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/seek/asked.rs"]
mod asked;

mod laws;

fn main() {}
