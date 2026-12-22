#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/effects/src/actor/contract.rs"]
pub mod contract;

#[path = "../../../rust/crates/effects/src/actor/passes.rs"]
pub mod passes;

mod laws;

fn main() {}
