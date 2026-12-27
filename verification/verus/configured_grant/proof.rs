#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/scalar/src/text_order.rs"]
pub mod text_order;
#[path = "../../../rust/crates/scalar/src/text_lookup.rs"]
pub mod text_lookup;

#[path = "../../../rust/crates/trust/src/rights/grant_step.rs"]
mod grant_step;
#[path = "../../../rust/crates/trust/src/rights/set.rs"]
mod set;
#[path = "../../../rust/crates/trust/src/rights/write_step.rs"]
mod write_step;

#[path = "../../../rust/crates/trust/src/principal/policy_step.rs"]
mod policy_step;

mod laws;

fn main() {}
