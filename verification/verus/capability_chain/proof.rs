#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
pub mod byte_order_keys;
#[path = "../../../rust/crates/scalar/src/lex_native.rs"]
pub mod lex_native;
#[path = "../../../rust/crates/scalar/src/key_bounds.rs"]
pub mod key_bounds;
#[path = "../../../rust/crates/value/src/key_range.rs"]
pub mod key_range;

#[path = "../../../rust/crates/trust/src/rights/grant_step.rs"]
mod grant_step;
#[path = "../../../rust/crates/trust/src/rights/set.rs"]
mod set;
#[path = "../../../rust/crates/trust/src/rights/write_step.rs"]
mod write_step;
mod rights { pub use crate::set::{Right, RightSet}; }

#[path = "../../../rust/crates/trust/src/capability/narrowing.rs"]
mod narrowing;
#[path = "../../../rust/crates/trust/src/capability/chain_step.rs"]
mod chain_step;
#[path = "../../../rust/crates/trust/src/capability/versions.rs"]
mod versions;

#[path = "../capability_narrowing/laws.rs"]
mod narrowing_laws;
mod laws;

fn main() {}
