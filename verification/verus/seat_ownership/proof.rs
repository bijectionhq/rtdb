#![feature(proc_macro_hygiene)]



#[path = "../../../rust/crates/cell/src/lifecycle/tenure.rs"]
mod tenure;

#[path = "../../../rust/crates/cell-membership/src/membership/absence_step.rs"]
mod absence;

#[path = "../../../rust/crates/cell/src/lifecycle/succession.rs"]
mod succession;

mod laws;

fn main() {}
