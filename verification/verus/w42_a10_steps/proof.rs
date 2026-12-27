#![feature(proc_macro_hygiene)]
#![forbid(unsafe_code)]

#[path = "../../../rust/crates/log/src/seat/seat_w32_step.rs"]
mod seat_w32_step;
#[path = "../../../rust/crates/cell-custody/src/logkeeper_logs/ended_nodes/ended_nodes_step.rs"]
mod ended_nodes_step;

mod laws;

fn main() {}
