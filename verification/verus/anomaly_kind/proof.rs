#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/value/src/outcome.rs"]
pub mod outcome;
#[path = "../../../rust/crates/value/src/error/kind.rs"]
pub mod kind;

mod laws;

fn main() {}
