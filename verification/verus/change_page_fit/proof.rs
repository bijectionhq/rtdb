#![feature(proc_macro_hygiene)]

mod laws;
#[path = "../../../rust/crates/adapter-services/src/verbs/change_step.rs"]
mod change_step;
#[path = "../../../rust/crates/typed-model/src/changes/delivery.rs"]
mod delivery;

fn main() {}
