#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/blob/src/store/store_step.rs"]
mod store_step;
#[path = "../../../rust/crates/columnar/src/rows_only/rows_only_step.rs"]
mod rows_only_step;
#[path = "../../../rust/crates/format/src/ipc/funded/funded_step.rs"]
mod funded_step;
#[path = "../../../rust/crates/format/src/ipc/projection/layout_step.rs"]
mod layout_step;
#[path = "../../../rust/crates/writer/src/pipeline/fork/fork_step.rs"]
mod fork_step;
#[path = "../../../rust/crates/writer/src/pipeline/writer/recovery/recovery_step.rs"]
mod recovery_step;

mod laws;

fn main() {}
