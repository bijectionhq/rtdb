#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/storage-encoding/src/order/matching_step.rs"]
mod matching_step;
#[path = "../../../rust/crates/cell-registers/src/standing/lawful_step.rs"]
mod lawful_step;
#[path = "../../../rust/crates/cell-registers/src/standing/next_step.rs"]
mod next_step;

mod laws;

fn main() {}
