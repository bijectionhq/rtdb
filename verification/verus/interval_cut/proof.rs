#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/storage-encoding/src/cut_tick.rs"]
pub mod cut_tick;

#[path = "../../../rust/crates/storage-encoding/src/day_carry.rs"]
pub mod day_carry;

mod laws;

fn main() {}
