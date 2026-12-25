#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/coord/line.rs"]
pub mod line;
pub mod coord { pub use crate::line::Version; }

#[path = "../../../rust/crates/index/src/router_rules.rs"]
mod router_rules;

mod laws;

fn main() {}
