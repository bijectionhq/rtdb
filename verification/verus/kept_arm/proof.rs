#![feature(proc_macro_hygiene)]

extern crate self as rtdb_typed;

#[path = "../../../rust/crates/typed/src/submit/branch.rs"]
mod branch;
pub mod submit { pub use crate::branch::Branch; }

#[path = "../../../rust/crates/tx/src/family/request/kept_arm.rs"]
mod kept_arm;

mod laws;

fn main() {}
