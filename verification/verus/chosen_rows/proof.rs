#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/value/src/algebra/cut.rs"]
pub mod algebra_cut;
pub mod algebra { pub use crate::algebra_cut as cut; }

#[path = "../../../rust/crates/value/src/rows.rs"]
mod rows;

mod laws;

fn main() {}
