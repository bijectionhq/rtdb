#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;

#[path = "../../../rust/crates/format/src/trie/reach_step.rs"]
pub mod reach_step;

/// The path at which `rtdb_format` has the module.
pub mod trie { pub use crate::reach_step; }

#[path = "../../../rust/crates/format/src/page_instants.rs"]
mod page_instants;

#[path = "../../../rust/crates/fold-persisted/src/persisted/page_times.rs"]
mod page_times;

mod laws;

fn main() {}
