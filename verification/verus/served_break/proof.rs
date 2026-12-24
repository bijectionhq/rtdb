#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/log/src/served/breaks.rs"]
pub mod breaks;
#[path = "../../../rust/crates/log/src/served/settle_step.rs"]
pub mod settle_step;

mod laws;

fn main() {}
