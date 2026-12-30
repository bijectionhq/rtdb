#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/scalar/src/lawful_keys.rs"]
mod lawful_keys;
#[path = "../../../rust/crates/scalar/src/timestamp_order.rs"]
mod timestamp_order;


#[path = "../../../rust/crates/tx/src/replay/newest_fact.rs"]
pub mod newest_fact;

#[path = "../../../rust/crates/fold-persisted/src/witness.rs"]
pub mod witness;

mod laws;

fn main() {}
