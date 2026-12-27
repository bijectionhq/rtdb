#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-services/src/data/adapter_step.rs"]
pub mod adapter_step;

#[path = "../../../rust/crates/adapter-services/src/verbs/verbs_step.rs"]
pub mod verbs_step;

#[path = "../../../rust/crates/adapter-services/src/protocol/decode/data_step.rs"]
pub mod data_step;

#[path = "../../../rust/crates/cell/src/lifecycle/pool_heads_step.rs"]
pub mod pool_heads_step;

#[path = "../../../rust/crates/cell-registers/src/records/routes/routes_step.rs"]
pub mod routes_step;

#[path = "../../../rust/crates/s3/src/blob_store_step.rs"]
pub mod blob_store_step;

mod laws;

fn main() {}
