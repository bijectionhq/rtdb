#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/identity/src/cell_authority/cell_authority_step.rs"]
mod cell_authority_step;
#[path = "../../../rust/crates/client/src/sketch/sketch_step.rs"]
mod sketch_step;
#[path = "../../../rust/crates/flight-sql/src/drain_gate/drain_gate_step.rs"]
mod drain_gate_step;

mod laws;

fn main() {}
