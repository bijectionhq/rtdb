#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/format/src/tag_marks.rs"]
mod tag_marks;

mod laws;

#[path = "../../../rust/crates/value/src/algebra/join.rs"]
pub mod algebra_join;
pub mod algebra { pub use crate::algebra_join as join; }

fn main() {}
