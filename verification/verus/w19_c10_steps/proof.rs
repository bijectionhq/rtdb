#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/partition_step.rs"]
mod partition_step;
#[path = "../../../rust/crates/storage-encoding/src/tzdb_step.rs"]
mod tzdb_step;
#[path = "../../../rust/crates/writer/src/pipeline/suspension_step.rs"]
mod suspension_step;
#[path = "../../../rust/crates/session/src/session_write/write_retry_step.rs"]
mod write_retry_step;
#[path = "../../../rust/crates/tx/src/transact/adapter_resolve/lowering_step.rs"]
mod lowering_step;
#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/feed/spans_step.rs"]
mod spans_step;

mod laws;

fn main() {}
