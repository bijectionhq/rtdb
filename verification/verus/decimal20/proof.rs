#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;

#[path = "../../../rust/crates/scalar/src/decimal20.rs"]
pub mod decimal20;

mod laws;

fn main() {}
