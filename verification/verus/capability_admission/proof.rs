#![feature(proc_macro_hygiene)]

mod laws;
#[path = "../../../rust/crates/trust/src/authorization/decision.rs"]
mod production;
#[path = "../../../rust/crates/trust/src/policy/decision.rs"]
mod policy;

fn main() {}
