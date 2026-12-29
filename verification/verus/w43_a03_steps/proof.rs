#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/query/src/sections/read/read_w43_step.rs"]
mod read_w43_step;
#[path = "../../../rust/crates/fold-persisted/src/persisted/timeseries_store/timeseries_store_w43_step.rs"]
mod timeseries_store_w43_step;

mod laws;

fn main() {}
