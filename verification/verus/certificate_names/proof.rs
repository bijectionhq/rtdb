#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

mod laws;
#[path = "../../../rust/crates/identity-records/src/pool_role.rs"]
mod pool_role;
#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/identity-records/src/names_step.rs"]
mod names_step;

fn main() {}
