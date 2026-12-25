#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/erasure/src/passes/erasure/swap/hold.rs"]
mod hold;
#[path = "../../../rust/crates/unit-store/src/publication/lease_step.rs"]
mod lease_step;

mod laws;
mod open;

fn main() {}
