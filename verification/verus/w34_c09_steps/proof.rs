#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell/src/head_access/fired_databases_w34_step.rs"]
mod fired_databases_w34_step;
#[path = "../../../rust/crates/cell/src/lifecycle/pool_heads_w34_step.rs"]
mod pool_heads_w34_step;
#[path = "../../../rust/crates/cell/src/agent/residency_w34_step.rs"]
mod residency_w34_step;
#[path = "../../../rust/crates/tx/src/transact/adapter_resolve/witness/witness_w34_step.rs"]
mod witness_w34_step;
#[path = "../../../rust/crates/erasure/src/passes/owed_erase_w34_step.rs"]
mod owed_erase_w34_step;
#[path = "../../../rust/crates/erasure/src/passes/erasure/census_names/census_names_w34_step.rs"]
mod census_names_w34_step;

mod laws;

fn main() {}
