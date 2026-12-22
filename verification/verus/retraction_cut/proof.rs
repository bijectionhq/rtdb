#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/coord/line.rs"]
pub mod coord;
#[path = "../../../rust/crates/format/src/timeseries/retraction_cut.rs"]
mod retraction_cut;

mod laws;

fn main() {}
