#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;

#[path = "../../../rust/crates/typed-model/src/read/series/verdict.rs"]
pub mod verdict;

#[path = "../../../rust/crates/typed-model/src/read/series/pages.rs"]
pub mod pages;

mod laws;

fn main() {}
