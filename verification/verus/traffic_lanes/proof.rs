#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/budget.rs"]
pub mod budget;
#[path = "../../../rust/crates/budget/src/traffic_lane/lanes.rs"]
mod lanes;

mod laws;

fn main() {}
