#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/reclaim-ledger/src/held_answers/ended.rs"]
pub mod ended;

#[path = "../../../rust/crates/reclaim-ledger/src/held_answers_step.rs"]
mod held_answers_step;

mod laws;

fn main() {}
