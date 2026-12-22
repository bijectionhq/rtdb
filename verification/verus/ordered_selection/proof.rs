#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/lex.rs"]
pub mod lex;

#[path = "../../../rust/crates/value/src/index_key/bound.rs"]
pub mod index_key;

#[path = "../../../rust/crates/typed/src/ordered_merge/selection.rs"]
mod production;
use production as selection;

#[path = "../../../rust/crates/typed/src/ordered_merge/page.rs"]
mod page;

mod laws;

fn main() {}
