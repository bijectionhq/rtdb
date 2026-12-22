#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/writer/src/pipeline/fresh/confirm_step.rs"]
pub mod confirm_step;

#[path = "../../../rust/crates/log/src/fresh/joining.rs"]
pub mod joining;

mod laws;

fn main() {}
