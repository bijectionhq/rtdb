#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/host/src/meters/key_home/key_home_w42_step.rs"]
mod key_home_w42_step;
#[path = "../../../rust/crates/cell-registers/src/registers/registers_w42_step.rs"]
mod registers_w42_step;

#[path = "../../../rust/crates/history/src/attachment/due/due_step.rs"]
mod due_step;

mod laws;

fn main() {}
