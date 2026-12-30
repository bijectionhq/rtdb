#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/scalar/src/lawful_keys.rs"]
mod lawful_keys;
#[path = "../../../rust/crates/scalar/src/timestamp_order.rs"]
mod timestamp_order;

#[path = "../../../rust/crates/catalog/src/fork_cap.rs"]
mod fork_cap;

#[path = "../../../rust/crates/catalog/src/manifest/standing.rs"]
mod standing;

#[path = "../../../rust/crates/catalog/src/manifest/span.rs"]
mod span;

#[path = "../../../rust/crates/fold-persisted/src/head/cold_input.rs"]
mod cold_input;

mod laws;

fn main() {}
