#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/value/src/lex.rs"]
pub mod lex;

#[path = "../../../rust/crates/value/src/decimal20.rs"]
pub mod decimal20;

mod laws;

fn main() {}
