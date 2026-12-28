#![feature(proc_macro_hygiene)]

extern crate self as rtdb_identity_records;

mod laws;
#[path = "../../../rust/crates/identity-records/src/pool_role.rs"]
mod pool_role;
#[path = "../../../rust/crates/identity/src/peer_step.rs"]
mod peer_step;

fn main() {}
