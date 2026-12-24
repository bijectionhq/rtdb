#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/outcome.rs"]
pub mod outcome;
#[path = "../../../rust/crates/value/src/error/kind.rs"]
pub mod kind;
pub mod error {
    pub use crate::kind::*;
}

#[path = "../../../rust/crates/lang/src/row_failure.rs"]
pub mod row_failure;

fn main() {}
