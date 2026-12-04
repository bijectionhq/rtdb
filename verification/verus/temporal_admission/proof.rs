#![feature(proc_macro_hygiene)]

mod laws;
#[path = "../../../rust/crates/temporal/src/event_step.rs"]
mod production;
#[path = "../../../rust/crates/query/src/owned_range_order.rs"]
mod owned_range_order;

fn main() {}

#[cfg(not(verus_keep_ghost))]
const CORRESPONDENCE: &[&str] = &[
    include_str!("../../../rust/crates/query/src/scan.rs"),
    include_str!("../../../rust/crates/query/src/read_capture.rs"),
    include_str!("../../../rust/crates/query/src/owned_range.rs"),
    include_str!("../../../rust/crates/node/src/node/durable_range.rs"),
    include_str!("../../../rust/crates/resolve/src/resolver.rs"),
];
