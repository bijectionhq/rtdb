#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell/src/agent/residency_w34_step.rs"]
mod residency_w34_step;
#[path = "../../../rust/crates/tx/src/transact/adapter_resolve/witness/witness_w34_step.rs"]
mod witness_w34_step;
#[path = "../../../rust/crates/gc/src/owed_erase_w34_step.rs"]
mod owed_erase_w34_step;

mod laws;

fn main() {}
