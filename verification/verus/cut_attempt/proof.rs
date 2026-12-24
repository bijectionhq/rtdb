#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/writer/src/pipeline/writer/cut_attempt.rs"]
mod cut_attempt;
#[path = "../../../rust/crates/writer/src/pipeline/writer/cut_action.rs"]
mod cut_action;
#[path = "../../../rust/crates/writer/src/pipeline/writer/cut_slot.rs"]
mod cut_slot;

mod laws;

fn main() {}
