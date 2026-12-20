#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/value/src/index_key/ordered.rs"]
pub mod index_key;

extern crate self as rtdb_value;

#[path = "../../../rust/crates/typed/src/seek/posting.rs"]
mod posting;

fn main() {}
