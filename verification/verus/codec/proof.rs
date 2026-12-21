#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/big_endian.rs"]
mod big_endian;

#[path = "../../../rust/crates/log/src/segment_log/record_frame.rs"]
mod record_frame;

mod codec;

mod laws;

fn main() {}
