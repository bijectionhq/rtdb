#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/log/src/head_annex/control.rs"]
mod control;

#[path = "../../../rust/crates/log/src/end_order/choice.rs"]
mod choice;

#[path = "../../../rust/crates/log/src/scoped_head/ownership.rs"]
mod ownership;

#[path = "../../../rust/crates/cell/src/lifecycle/tenure.rs"]
mod tenure;

#[path = "../../../rust/crates/cell-membership/src/membership/absence_step.rs"]
mod absence;

#[path = "../../../rust/crates/cell/src/lifecycle/succession.rs"]
mod succession;

mod laws;

fn main() {}
