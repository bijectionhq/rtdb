#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/fold-persisted/src/history/reservation/standing.rs"]
mod standing;

mod laws;

fn main() {}
