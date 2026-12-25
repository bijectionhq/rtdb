#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/log/src/scope_step.rs"]
pub mod scope_step;

#[path = "../../../rust/crates/log/src/segment_step.rs"]
pub mod segment_step;

#[path = "../../../rust/crates/log/src/head_step.rs"]
pub mod head_step;

#[path = "../../../rust/crates/log/src/seat_step.rs"]
pub mod seat_step;

mod laws;

fn main() {}
