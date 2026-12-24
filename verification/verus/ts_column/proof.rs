#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/field.rs"]
mod field;
#[path = "../../../rust/crates/format/src/timeseries/column_frame.rs"]
mod column_frame;
#[path = "../../../rust/crates/format/src/timeseries/block_frame.rs"]
mod block_frame;

mod laws;

fn main() {}
