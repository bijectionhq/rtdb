#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/outcome.rs"]
pub mod outcome;
#[path = "../../../rust/crates/value/src/ending.rs"]
pub mod ending;

#[path = "../../../rust/crates/writer/src/pipeline/writer/attempt_error.rs"]
mod attempt_error;
#[path = "../../../rust/crates/writer/src/pipeline/writer/recovery/failure.rs"]
mod failure;
#[path = "../../../rust/crates/writer/src/pipeline/writer/recovery/recovery_step.rs"]
mod recovery_step;

mod laws;

fn main() {}
