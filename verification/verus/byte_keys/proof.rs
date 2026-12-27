#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/scalar/src/lex_native.rs"]
mod lex_native;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
mod byte_order_keys;
#[path = "../../../rust/crates/scalar/src/comparison.rs"]
mod comparison;
#[path = "../../../rust/crates/scalar/src/lookup.rs"]
mod lookup;

mod laws;

fn main() {}
