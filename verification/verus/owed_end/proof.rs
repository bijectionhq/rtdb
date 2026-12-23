#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/coord/line.rs"]
pub mod coord;

#[path = "../../../rust/crates/fold-persisted/src/persisted/timeseries_store/slot_end.rs"]
mod slot_end;
#[path = "../../../rust/crates/fold-persisted/src/persisted/timeseries_store/owed_end.rs"]
mod owed_end;

mod laws;

fn main() {}
