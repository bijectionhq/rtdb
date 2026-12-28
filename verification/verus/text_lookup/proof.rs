#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/scalar/src/text_order.rs"]
mod text_order;
#[path = "../../../rust/crates/scalar/src/text_lookup.rs"]
mod text_lookup;
#[path = "../../../rust/crates/schema-vocab/src/primary_key.rs"]
mod primary_key;

mod laws;

fn main() {}
