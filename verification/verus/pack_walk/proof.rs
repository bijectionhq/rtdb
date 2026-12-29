#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
#[path = "../../../rust/crates/reclaim-ledger/src/seal_archive_step.rs"]
mod seal_archive_step;

mod laws;

fn main() {}
