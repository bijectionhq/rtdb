#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;
#[path = "../../../rust/crates/value/src/outcome.rs"]
pub mod outcome;

#[path = "../../../rust/crates/cell/src/control/repeat_ask.rs"]
mod repeat_ask;

mod laws;

fn main() {}
