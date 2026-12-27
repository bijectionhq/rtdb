#![feature(proc_macro_hygiene)]
#![forbid(unsafe_code)]

#[path = "../../../rust/crates/typed-memory/src/memory/memory_w50_step.rs"]
mod memory_w50_step;
#[path = "../../../rust/crates/typed-memory/src/memory/state/state_w50_step.rs"]
mod state_w50_step;

mod laws;

fn main() {}
