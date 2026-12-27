#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-memory/src/memory/control_step.rs"]
mod control_step;
#[path = "../../../rust/crates/adapter-api/src/typed/outcome_step.rs"]
mod outcome_step;
#[path = "../../../rust/crates/adapter-api/src/typed/purge_step.rs"]
mod purge_step;
#[path = "../../../rust/crates/host/src/admission_roots_step.rs"]
mod admission_roots_step;
#[path = "../../../rust/crates/cell-custody/src/logkeeper_logs/ended_nodes/ended_nodes_step.rs"]
mod ended_nodes_step;
#[path = "../../../rust/crates/text/src/letters/letters_step.rs"]
mod letters_step;

mod laws;

fn main() {}
