#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/format/src/field.rs"]
mod field;
#[path = "../../../rust/crates/format/src/timeseries/column_frame.rs"]
mod column_frame;
#[path = "../../../rust/crates/format/src/timeseries/block_frame.rs"]
mod block_frame;

mod laws;

fn main() {}
