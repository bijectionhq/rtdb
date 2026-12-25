#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/coord/line.rs"]
pub mod coord;

#[path = "../../../rust/crates/fold-core/src/publish_step.rs"]
mod publish_step;

#[path = "../../../rust/crates/fold-core/src/forget_rule.rs"]
mod forget_rule;

#[path = "../../../rust/crates/fold-core/src/publish_rule.rs"]
mod publish_rule;

mod laws;

fn main() {}
