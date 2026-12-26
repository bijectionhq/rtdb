#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/durable_roots/birth_order.rs"]
mod birth_order;

#[path = "../../../rust/crates/history/src/basis/line_start.rs"]
mod line_start;

mod laws;

fn main() {}
