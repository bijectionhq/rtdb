#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/span_walk.rs"]
pub mod span_walk;
#[path = "../../../rust/crates/writer/src/pipeline/cut_evidence/pack_walk.rs"]
mod pack_walk;

mod laws;

fn main() {}
