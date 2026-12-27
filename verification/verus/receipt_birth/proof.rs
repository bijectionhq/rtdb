#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

mod laws;
#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/trust/src/receipt_namespace/f2/birth_step.rs"]
mod birth_step;

fn main() {}
