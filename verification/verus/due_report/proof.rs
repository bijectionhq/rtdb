#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/attachment/src/due/first_step.rs"]
mod first_step;
#[path = "../../../rust/crates/attachment/src/due/report_step.rs"]
mod report_step;

mod laws;

#[path = "../../../rust/crates/value/src/algebra/join.rs"]
pub mod algebra_join;
pub mod algebra { pub use crate::algebra_join as join; }

fn main() {}
