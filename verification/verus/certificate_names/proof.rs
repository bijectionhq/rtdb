#![feature(proc_macro_hygiene)]

extern crate self as rtdb_identity_records;
extern crate self as rtdb_scalar;

mod laws;
#[path = "../../../rust/crates/identity-records/src/pool_role.rs"]
mod pool_role;
#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/identity-records/src/names_step.rs"]
mod names_step;
#[path = "../../../rust/crates/identity-records/src/subject_step.rs"]
mod subject_step;
#[path = "../../../rust/crates/identity/src/urn/urn_step.rs"]
mod urn_step;

fn main() {}
