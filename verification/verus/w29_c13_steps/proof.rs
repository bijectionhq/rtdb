#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell/src/lifecycle/desk/operations/operations_w29_step.rs"]
mod operations_w29_step;
#[path = "../../../rust/crates/erasure/src/passes/erasure/swap/swap_w29_step.rs"]
mod swap_w29_step;
#[path = "../../../rust/crates/catalog/src/publish/publish_w29_step.rs"]
mod publish_w29_step;

mod laws;

fn main() {}
