#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed/src/erase/stray_posting.rs"]
mod stray_posting;
#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/carried_step.rs"]
mod carried_step;

mod laws;

fn main() {}
