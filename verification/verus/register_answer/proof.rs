#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/store/src/register/answer_step.rs"]
mod answer_step;

#[path = "../../../rust/crates/blob/src/mutation/mutation_step.rs"]
mod mutation_step;

mod laws;

fn main() {}
