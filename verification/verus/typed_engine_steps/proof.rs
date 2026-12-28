#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-model/src/submit/submit_step.rs"]
pub mod submit_step;

#[path = "../../../rust/crates/typed-model/src/read/read_step.rs"]
pub mod read_step;

mod laws;

fn main() {}
