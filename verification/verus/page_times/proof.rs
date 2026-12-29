#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;

#[path = "../../../rust/crates/format/src/page_times.rs"]
mod page_times;

mod laws;

fn main() {}
