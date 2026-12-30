#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/erase-ledger/src/purge_step.rs"]
mod purge_step;
#[path = "../../../rust/crates/writer/src/pipeline/cut_evidence/home_archive_step.rs"]
mod home_archive_step;
#[path = "../../../rust/crates/reclaim-ledger/src/seal_archive_step.rs"]
mod seal_archive_step;
#[path = "../../../rust/crates/pgwire/src/codec/text/json_input_step.rs"]
mod json_input_step;
#[path = "../../../rust/crates/resolve/src/resolver/transaction_documents_step.rs"]
mod transaction_documents_step;
#[path = "../../../rust/crates/cell/src/lifecycle/placed_caller_step.rs"]
mod placed_caller_step;
#[path = "../../../rust/crates/cell/src/pool_ceiling/pool_ceiling_step.rs"]
mod pool_ceiling_step;
#[path = "../../../rust/crates/deploy/src/providers/registers_step.rs"]
mod registers_step;

mod laws;

fn main() {}
