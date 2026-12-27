#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/value/src/error/after_apply_step.rs"]
mod after_apply_step;
#[path = "../../../rust/crates/cell/src/lifecycle/birth_deadlines_step.rs"]
mod birth_deadlines_step;
#[path = "../../../rust/crates/aws-dr/src/witness_registers_step.rs"]
mod witness_registers_step;

mod laws;

fn main() {}
