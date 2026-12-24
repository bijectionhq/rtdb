#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/lex.rs"]
pub mod lex;

#[path = "../../../rust/crates/value/src/byte_order_keys.rs"]
pub mod byte_order_keys;
#[path = "../../../rust/crates/value/src/lex_native.rs"]
pub mod lex_native;

#[path = "../../../rust/crates/value/src/index_key/span.rs"]
pub mod span;

mod laws;

fn main() {}
