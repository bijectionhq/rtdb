#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed/src/changes/window_step.rs"]
pub mod window_step;
#[path = "../../../rust/crates/typed/src/changes/envelope.rs"]
pub mod envelope;

mod laws;

fn main() {}
