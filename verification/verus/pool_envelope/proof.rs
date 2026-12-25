#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/format_tag.rs"]
pub mod format_tag;

#[path = "../../../rust/crates/keys/src/pool_lineage/envelope.rs"]
mod envelope;

mod laws;

fn main() {}
