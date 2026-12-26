#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/format/src/run_index/run_index_step.rs"]
mod run_index_step;
#[path = "../../../rust/crates/cell/src/lifecycle/node_heads_step.rs"]
mod node_heads_step;
#[path = "../../../rust/crates/tx/src/typed/router_maintenance_step.rs"]
mod router_maintenance_step;
#[path = "../../../rust/crates/blob/src/probe_step.rs"]
mod probe_step;
#[path = "../../../rust/crates/keys/src/keyrings/keyring/keyring_step.rs"]
mod keyring_step;
#[path = "../../../rust/crates/budget/src/credit_step.rs"]
mod credit_step;

mod laws;

fn main() {}
