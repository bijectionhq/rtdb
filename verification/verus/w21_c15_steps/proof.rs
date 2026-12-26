#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/value/src/decimal_text_step.rs"]
mod decimal_text_step;
#[path = "../../../rust/crates/adapter-server/src/protocol/change_feed_step.rs"]
mod change_feed_step;
#[path = "../../../rust/crates/log/src/database_scope/terminal_segments_step.rs"]
mod terminal_segments_step;
#[path = "../../../rust/crates/reclaim/src/readings_step.rs"]
mod readings_step;
#[path = "../../../rust/crates/cell/src/lifecycle/seats/asked_dues_step.rs"]
mod asked_dues_step;

#[path = "../../../rust/crates/format/src/ipc_decimal_step.rs"]
mod ipc_decimal_step;

mod laws;

fn main() {}
