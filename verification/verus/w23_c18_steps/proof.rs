#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;
#[path = "../../../rust/crates/value/src/stretch.rs"]
pub mod stretch;
#[path = "../../../rust/crates/log/src/recovery_history/ship_step.rs"]
mod ship_step;

#[path = "../../../rust/crates/query-scan/src/projection_step.rs"]
mod projection_step;
#[path = "../../../rust/crates/tx/src/transact/adapter_resolve/judgment_step.rs"]
mod judgment_step;
#[path = "../../../rust/crates/tx/src/transact/adapter_resolve/receipt_step.rs"]
mod receipt_step;
#[path = "../../../rust/crates/cell/src/fence_rebuild_step.rs"]
mod fence_rebuild_step;
#[path = "../../../rust/crates/fold-persisted/src/durable_roots/publication/files_step.rs"]
mod files_step;
#[path = "../../../rust/crates/pg-codec/src/pg_type_step.rs"]
mod pg_type_step;

mod laws;

fn main() {}
