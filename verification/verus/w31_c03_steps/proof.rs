#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/history/src/archive_step.rs"]
mod archive_step;
#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/reader_w31_step.rs"]
mod reader_w31_step;
#[path = "../../../rust/crates/cell/src/lifecycle/acts/terminal/terminal_w31_step.rs"]
mod terminal_w31_step;

mod laws;

fn main() {}
