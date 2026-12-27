#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/restore-plan/src/path_step.rs"]
mod path_step;

#[path = "../../../rust/crates/log/src/segment_log/replay_order.rs"]
mod replay_order;

mod laws;

fn main() {}
