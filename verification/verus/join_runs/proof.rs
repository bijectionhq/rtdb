#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/algebra/cut.rs"]
pub mod algebra_cut;
pub mod algebra { pub use crate::algebra_cut as cut; }

#[path = "../../../rust/crates/value/src/rows.rs"]
pub mod rows;

#[path = "../../../rust/crates/typed-model/src/planning/join_runs.rs"]
mod join_runs;

mod laws;

fn main() {}
