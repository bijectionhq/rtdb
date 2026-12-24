#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/value/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/value/src/text_order.rs"]
mod text_order;
#[path = "../../../rust/crates/value/src/text_lookup.rs"]
mod text_lookup;

mod laws;

fn main() {}
