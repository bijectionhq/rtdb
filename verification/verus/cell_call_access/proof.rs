#![feature(proc_macro_hygiene)]

extern crate self as rtdb_trust;
#[path = "../../../rust/crates/trust/src/access_step.rs"]
pub mod access_step;
pub mod access { pub use crate::access_step::AccessVerb; }
#[path = "../../../rust/crates/adapter-services/src/cell/service/call_step.rs"]
mod call_step;
#[path = "../../../rust/crates/adapter-services/src/cell/lifecycle/verb_step.rs"]
mod verb_step;
mod laws;

fn main() {}
