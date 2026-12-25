#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/outcome.rs"]
pub mod outcome;
#[path = "../../../rust/crates/value/src/error/kind.rs"]
pub mod kind;
pub mod error { pub use crate::kind::AnomalyCategory; }

#[path = "../../../rust/crates/maintenance/src/jobs/section_step.rs"]
mod section_step;

mod laws;

fn main() {}
