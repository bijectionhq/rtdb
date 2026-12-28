#![feature(proc_macro_hygiene)]

extern crate self as rtdb_scalar;

mod laws;
#[path = "../../../rust/crates/auth/src/login_step.rs"]
mod login_step;
#[path = "../../../rust/crates/trust/src/principal/principal_step.rs"]
mod principal_step;
#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;

fn main() {}
