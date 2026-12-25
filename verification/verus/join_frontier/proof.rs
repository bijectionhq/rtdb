#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/algebra/cut.rs"]
pub mod algebra_cut;
pub mod algebra { pub use crate::algebra_cut as cut; }
#[path = "../../../rust/crates/value/src/rows.rs"]
pub mod rows;

#[path = "../../../rust/crates/typed/src/planning/join_runs.rs"]
pub mod join_runs;
pub mod planning { pub use crate::join_runs; }
#[path = "../../../rust/crates/typed/src/query/join_mode.rs"]
pub mod join_mode;
#[path = "../../../rust/crates/typed/src/query/join_frontier.rs"]
mod join_frontier;

mod laws;

fn main() {}
