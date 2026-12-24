#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/value/src/byte_order_keys.rs"]
pub mod byte_order_keys;
#[path = "../../../rust/crates/typed/src/generation_floor/floor.rs"]
mod floor;

mod laws;

fn main() {}
