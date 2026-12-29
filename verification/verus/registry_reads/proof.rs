#![feature(proc_macro_hygiene)]

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/query/src/sections/query_witness/registry_reads.rs"]
mod registry_reads;

fn main() {}
