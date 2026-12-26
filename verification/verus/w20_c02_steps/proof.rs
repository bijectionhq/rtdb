#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/budget/src/allocation/allocation_step.rs"]
mod allocation_step;
#[path = "../../../rust/crates/columnar/src/decimal/decimal_step.rs"]
mod decimal_step;

mod laws;

fn main() {}
