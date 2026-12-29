#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/tx-derive/src/family/request/request_step.rs"]
mod request_step;
#[path = "../../../rust/crates/tx-derive/src/publication/publication_step.rs"]
mod publication_step;
#[path = "../../../rust/crates/tx/src/transact/receipts/receipts_step.rs"]
mod receipts_step;
#[path = "../../../rust/crates/tx/src/transact/adapter_resolve/rows/rows_step.rs"]
mod rows_step;
#[path = "../../../rust/crates/writer/src/pipeline/writer/append/append_step.rs"]
mod append_step;
#[path = "../../../rust/crates/history/src/attachment/due/due_step.rs"]
mod due_step;
#[path = "../../../rust/crates/writer-index/src/index_stages/registry_step.rs"]
mod registry_step;

mod laws;

fn main() {}
