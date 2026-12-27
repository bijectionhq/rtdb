#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/columnar/src/builders/builder_step.rs"]
mod builder_step;
#[path = "../../../rust/crates/format/src/event/event_step.rs"]
mod event_step;
#[path = "../../../rust/crates/schema-vocab/src/event/event_step.rs"]
mod schema_event_step;
#[path = "../../../rust/crates/format/src/batch_ipc/ipc_step.rs"]
mod ipc_step;
#[path = "../../../rust/crates/fold-persisted/src/head/head_step.rs"]
mod head_step;
#[path = "../../../rust/crates/fold-persisted/src/persisted/timeseries_store/store_step.rs"]
mod store_step;
#[path = "../../../rust/crates/fold-persisted/src/snapshot/snapshot_step.rs"]
mod snapshot_step;

mod laws;

fn main() {}
