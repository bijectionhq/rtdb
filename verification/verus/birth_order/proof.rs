#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/durable_roots/birth_order.rs"]
mod birth_order;

#[path = "../../../rust/crates/fold-persisted/src/history/fork_child/line_start.rs"]
mod line_start;

mod laws;

fn main() {}
