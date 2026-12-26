#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/value/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/value/src/ordered_hex/fixed.rs"]
mod fixed;
#[path = "../../../rust/crates/value/src/ordered_hex/shortest.rs"]
mod shortest;
mod laws;

fn main() {}
