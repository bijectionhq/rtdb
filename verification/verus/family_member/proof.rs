#![feature(proc_macro_hygiene)]

mod laws;
#[path = "../../../rust/crates/typed-memory/src/memory/family_step.rs"]
mod family_step;
#[path = "../../../rust/crates/typed-memory/src/memory/family/transition/transition_w30_step.rs"]
mod transition_w30_step;

fn main() {}
