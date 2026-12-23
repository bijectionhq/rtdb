#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/outcome.rs"]
pub mod outcome;
#[path = "../../../rust/crates/value/src/ending.rs"]
pub mod ending;

#[path = "../../../rust/crates/writer/src/pipeline/writer/submission/burst_step.rs"]
mod burst_step;

mod laws;

fn main() {}
