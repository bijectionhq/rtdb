#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/value/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/value/src/lex_native.rs"]
mod lex_native;
#[path = "../../../rust/crates/value/src/byte_order_keys.rs"]
mod byte_order_keys;
#[path = "../../../rust/crates/value/src/comparison.rs"]
mod comparison;
#[path = "../../../rust/crates/value/src/lookup.rs"]
mod lookup;

mod laws;

fn main() {}
