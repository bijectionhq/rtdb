#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/value/src/zone/zone_w35_step.rs"]
mod zone_w35_step;
#[path = "../../../rust/crates/reclaim-ledger/src/collection/collection_w35_step.rs"]
mod collection_w35_step;
#[path = "../../../rust/crates/tx/src/transact/receipts/receipts_w35_step.rs"]
mod receipts_w35_step;
#[path = "../../../rust/crates/writer/src/pipeline/grant/grant_w35_step.rs"]
mod grant_w35_step;

mod laws;

fn main() {}
