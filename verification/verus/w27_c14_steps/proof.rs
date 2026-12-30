#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/value/src/error/after_apply_step.rs"]
mod after_apply_step;
#[path = "../../../rust/crates/deploy/src/aws_dr/witness_registers_step.rs"]
mod witness_registers_step;

mod laws;

fn main() {}
