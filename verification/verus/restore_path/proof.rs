#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/writer/src/pipeline/restore/path_step.rs"]
mod path_step;

#[path = "../../../rust/crates/log/src/segment_log/replay_order.rs"]
mod replay_order;

mod laws;

fn main() {}
