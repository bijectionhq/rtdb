#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/erasure/src/passes/erasure/upload_claim.rs"]
mod upload_claim;
#[path = "../../../rust/crates/erasure/src/passes/erasure/retained.rs"]
mod retained;
#[path = "../../../rust/crates/erase-ledger/src/settled/roots.rs"]
mod roots;
#[path = "../../../rust/crates/fold-core/src/publish_step.rs"]
mod publish_step;

mod laws;

fn main() {}
