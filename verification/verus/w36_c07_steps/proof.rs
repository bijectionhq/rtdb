#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/reclaim-ledger/src/collection/collection_w36_step.rs"]
mod collection_w36_step;
#[path = "../../../rust/crates/log/src/segment_log/consumed/consumed_w36_step.rs"]
mod consumed_w36_step;
#[path = "../../../rust/crates/tx/src/errors/errors_w36_step.rs"]
mod errors_w36_step;

mod laws;

fn main() {}
