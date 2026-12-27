#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-memory/src/durable/checkpoint/checkpoint_step.rs"]
mod checkpoint_step;
#[path = "../../../rust/crates/format/src/parquet/pages/pages_step.rs"]
mod pages_step;
#[path = "../../../rust/crates/adapter-api/src/evidence/pool_step.rs"]
mod pool_step;
#[path = "../../../rust/crates/adapter-api/src/evidence/seal_step.rs"]
mod seal_step;
#[path = "../../../rust/crates/adapter-api/src/evidence/read_selection/selection_step.rs"]
mod selection_step;
#[path = "../../../rust/crates/identity/src/issuance/issuance_step.rs"]
mod issuance_step;
#[path = "../../../rust/crates/adapter-services/src/admin/service_step.rs"]
mod service_step;
#[path = "../../../rust/crates/columnar/src/charge_step.rs"]
mod charge_step;
#[path = "../../../rust/crates/columnar/src/funded_step.rs"]
mod funded_step;
#[path = "../../../rust/crates/columnar/src/memory/memory_step.rs"]
mod memory_step;

mod laws;

fn main() {}
