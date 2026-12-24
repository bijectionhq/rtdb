#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed/src/changes/lane_birth.rs"]
mod lane_birth;
#[path = "../../../rust/crates/fold-persisted/src/history/named_line/named_step.rs"]
mod named_step;

mod laws;

fn main() {}
