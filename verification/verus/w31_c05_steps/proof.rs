#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/erase-ledger/src/purge_w31_step.rs"]
mod purge_w31_step;
#[path = "../../../rust/crates/erasure/src/passes/erasure/swap/swap_w31_step.rs"]
mod swap_w31_step;
#[path = "../../../rust/crates/adapter-feeds/src/feeds/adapter_read/adapter_read_w31_step.rs"]
mod adapter_read_w31_step;

mod laws;

fn main() {}
