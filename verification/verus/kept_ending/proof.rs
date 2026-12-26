#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/index/src/kept_total/ending.rs"]
mod ending;

#[path = "../../../rust/crates/fold-persisted/src/history/expiry_carries/checkpoint.rs"]
mod checkpoint;

mod laws;

fn main() {}
