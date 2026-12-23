#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;
#[path = "../../../rust/crates/value/src/outcome.rs"]
pub mod outcome;
#[path = "../../../rust/crates/value/src/ending.rs"]
pub mod ending;
#[path = "../../../rust/crates/adapter-server/src/protocol/verb/table.rs"]
mod table;
mod protocol { pub use crate::table::Verb; }
#[path = "../../../rust/crates/adapter-server/src/protocol/verb/ingress_step.rs"]
mod ingress_step;
mod laws;

fn main() {}
