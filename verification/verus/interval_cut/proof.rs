#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/value/src/cut_tick.rs"]
pub mod cut_tick;

#[path = "../../../rust/crates/value/src/day_carry.rs"]
pub mod day_carry;

mod laws;

fn main() {}
