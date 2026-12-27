#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/tx/src/claim_step.rs"]
mod claim_step;

extern crate self as rtdb_domain;
#[path = "../../../rust/crates/domain/src/liveness.rs"]
pub mod liveness;

mod laws;

fn main() {}
