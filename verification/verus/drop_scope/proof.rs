#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/writer/src/pipeline/flush/drop_scope.rs"]
mod drop_scope;

#[path = "../../../rust/crates/reclaim-ledger/src/collection/retirement.rs"]
mod retirement;

mod laws;

fn main() {}
