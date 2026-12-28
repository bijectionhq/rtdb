#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
pub mod coord;
#[path = "../../../rust/crates/fold-persisted/src/persisted/timeseries_store/block_dates.rs"]
mod block_dates;

mod laws;

fn main() {}
