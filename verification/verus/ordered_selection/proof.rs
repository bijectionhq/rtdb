#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/lex.rs"]
pub mod lex;

#[path = "../../../rust/crates/typed/src/ordered_merge/selection.rs"]
mod production;

mod laws;

fn main() {}
