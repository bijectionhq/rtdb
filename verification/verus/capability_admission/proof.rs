#![feature(proc_macro_hygiene)]

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;

#[path = "../../../rust/crates/trust/src/rights/set.rs"]
mod set;
mod rights { pub use crate::set::{Right, RightSet}; }

mod laws;
#[path = "../../../rust/crates/trust/src/authorization/decision.rs"]
mod production;
#[path = "../../../rust/crates/trust/src/policy/decision.rs"]
mod policy;

fn main() {}
