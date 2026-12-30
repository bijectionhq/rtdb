#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/scalar/src/lawful_keys.rs"]
mod lawful_keys;
#[path = "../../../rust/crates/scalar/src/timestamp_order.rs"]
mod timestamp_order;

#[path = "../../../rust/crates/format/src/trie/reach_step.rs"]
pub mod reach_step;

/// The path at which `rtdb_format` has the module.
pub mod trie { pub use crate::reach_step; }

#[path = "../../../rust/crates/format/src/page_instants.rs"]
mod page_instants;

#[path = "../../../rust/crates/format/src/page_times.rs"]
mod page_times;

mod laws;

fn main() {}
