#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;
#[path = "../../../rust/crates/value/src/outcome.rs"]
pub mod outcome;
#[path = "../../../rust/crates/value/src/ending.rs"]
pub mod ending;
#[path = "../../../rust/crates/adapter-services/src/protocol/status/class.rs"]
mod class;
#[path = "../../../rust/crates/adapter-services/src/protocol/status/effect.rs"]
mod effect;
#[path = "../../../rust/crates/adapter-services/src/protocol/verb/table.rs"]
mod table;

mod laws;

fn main() {}
