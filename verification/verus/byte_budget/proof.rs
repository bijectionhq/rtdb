#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/budget/src/workspace/meter.rs"]
pub mod meter;

#[path = "../../../rust/crates/budget/src/memory/overdraft.rs"]
mod overdraft;

mod laws;

fn main() {}
