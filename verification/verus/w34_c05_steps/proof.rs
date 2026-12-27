#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-memory/src/durable/population/population_step.rs"]
mod population_step;
#[path = "../../../rust/crates/cell/src/lifecycle/desk/genesis/genesis_w34_step.rs"]
mod genesis_w34_step;
#[path = "../../../rust/crates/columnar/src/documents/documents_w34_step.rs"]
mod documents_w34_step;

mod laws;

fn main() {}
