#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/plan/src/failure_step.rs"]
pub mod failure_step;

#[path = "../../../rust/crates/scalar/src/truth.rs"]
pub mod truth;

mod laws;

fn main() {}
