#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/query-operators/src/sort/top_k/top_k_step.rs"]
mod top_k_step;
#[path = "../../../rust/crates/geometry/src/union/contributions.rs"]
mod contributions;
#[path = "../../../rust/crates/geometry/src/union_step.rs"]
mod union_step;
#[path = "../../../rust/crates/cell/src/lifecycle/region_recovery/source_step.rs"]
mod source_step;
#[path = "../../../rust/crates/keys/src/keyrings/keyring/format_step.rs"]
mod format_step;
#[path = "../../../rust/crates/tx/src/transact/adapter_resolve/erasure_step.rs"]
mod erasure_step;
#[path = "../../../rust/crates/cell/src/lifecycle/acts/restoration_step.rs"]
mod restoration_step;

mod laws;

fn main() {}
