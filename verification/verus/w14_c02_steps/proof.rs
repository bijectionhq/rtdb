#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/database/src/read_files/read_files_step.rs"]
mod read_files_step;
#[path = "../../../rust/crates/database/src/handle_step.rs"]
mod handle_step;
#[path = "../../../rust/crates/erasure/src/passes/erasure/audit/content_step.rs"]
mod content_step;
#[path = "../../../rust/crates/fold-persisted/src/index/sql/sql_step.rs"]
mod sql_step;
#[path = "../../../rust/crates/cell/src/lifecycle/desk/operations/operations_step.rs"]
mod operations_step;
#[path = "../../../rust/crates/writer/src/pipeline/restore/record_step.rs"]
mod record_step;

mod laws;

fn main() {}
