#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
pub mod coord;

#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;

#[path = "../../../rust/crates/history/src/basis/interval.rs"]
pub mod interval;

#[path = "../../../rust/crates/fold-persisted/src/history/restore/restore_cut.rs"]
mod restore_cut;

mod laws;

fn main() {}
