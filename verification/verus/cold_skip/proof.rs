#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;

#[path = "../../../rust/crates/catalog/src/fork_cap.rs"]
mod fork_cap;

#[path = "../../../rust/crates/catalog/src/cold_manifest/standing.rs"]
mod standing;

#[path = "../../../rust/crates/catalog/src/cold_manifest/span.rs"]
mod span;

mod laws;

fn main() {}
