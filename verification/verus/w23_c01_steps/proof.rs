#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-memory/src/memory/control_step.rs"]
mod control_step;
#[path = "../../../rust/crates/cell-custody/src/logkeeper_logs/ended_nodes/ended_nodes_step.rs"]
mod ended_nodes_step;
#[path = "../../../rust/crates/text/src/letters/letters_step.rs"]
mod letters_step;

mod laws;

fn main() {}
