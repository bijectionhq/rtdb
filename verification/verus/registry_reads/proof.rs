#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/typed-engine/src/recorded_answer/registry_reads.rs"]
mod registry_reads;

fn main() {}
