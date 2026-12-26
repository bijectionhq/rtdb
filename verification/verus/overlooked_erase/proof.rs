#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/erase-ledger/src/failed_read/decision.rs"]
mod decision;

#[path = "../../../rust/crates/erasure/src/overlooked.rs"]
mod overlooked;

mod laws;

fn main() {}
