#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/algebra/members.rs"]
pub mod members;
pub mod algebra { pub use crate::members; }

#[path = "../../../rust/crates/unit-store/src/lineage/chain.rs"]
mod chain;

fn main() {}
