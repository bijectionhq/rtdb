#![feature(proc_macro_hygiene)]

extern crate self as rtdb_scalar;

mod laws;
#[path = "../../../rust/crates/auth/src/oidc/proof_step.rs"]
mod proof_step;
#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;

fn main() {}
