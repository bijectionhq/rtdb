#![feature(proc_macro_hygiene)]

// The area `reclaim_kernel` verifies this one.
#[path = "../../../rust/crates/reclaim-ledger/src/collection/retirement.rs"]
mod retirement;
#[path = "../../../rust/crates/reclaim-ledger/src/collection/drop_gate.rs"]
mod drop_gate;

mod laws;

fn main() {}
