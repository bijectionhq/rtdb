#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/db/src/commissioning/entry.rs"]
mod entry;
#[path = "../../../rust/crates/db/src/journal/record_frame.rs"]
mod record_frame;
#[path = "../../../rust/crates/db/src/journal/replay_order.rs"]
mod replay_order;

mod laws;

fn main() {}
