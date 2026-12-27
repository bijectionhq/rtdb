#![feature(proc_macro_hygiene)]
#![forbid(unsafe_code)]

#[path = "../../../rust/crates/typed-memory/src/memory/memory_w50_step.rs"]
mod memory_w50_step;
#[path = "../../../rust/crates/typed-memory/src/memory/state/state_w50_step.rs"]
mod state_w50_step;

#[path = "../../../rust/crates/typed-memory/src/memory/reads/reads_w31_step.rs"]
mod reads_w31_step;
#[path = "../../../rust/crates/typed-memory/src/memory/submissions_step.rs"]
mod submissions_step;

mod laws;

fn main() {}
