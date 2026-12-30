#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/scalar/src/lawful_keys.rs"]
mod lawful_keys;
#[path = "../../../rust/crates/scalar/src/timestamp_order.rs"]
mod timestamp_order;

#[path = "../../../rust/crates/fold-persisted/src/history/retention/floor.rs"]
mod floor;

#[path = "../../../rust/crates/history/src/restored_claims.rs"]
mod restored_claims;

mod laws;

fn main() {}
