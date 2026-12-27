#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-memory/src/durable/local/local_w42_step.rs"]
mod local_w42_step;
#[path = "../../../rust/crates/fold-persisted/src/history/held_copies/held_copies_w42_step.rs"]
mod held_copies_w42_step;

mod laws;

fn main() {}
