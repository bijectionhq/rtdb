#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/columnar/src/arguments_step.rs"]
mod arguments_step;

#[path = "../../../rust/crates/columnar/src/batch_step.rs"]
pub mod col_batch_step;

#[path = "../../../rust/crates/columnar/src/batch_work_step.rs"]
mod batch_work_step;

#[path = "../../../rust/crates/ipc/src/read_step.rs"]
pub mod ipc_read_step;

#[path = "../../../rust/crates/format/src/ipc/file_step.rs"]
pub mod ipc_file_step;

#[path = "../../../rust/crates/format/src/metadata/metadata_step.rs"]
pub mod metadata_step;

#[path = "../../../rust/crates/format/src/batch/batch_step.rs"]
pub mod fmt_batch_step;

mod laws;

fn main() {}
