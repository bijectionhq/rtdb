#![feature(proc_macro_hygiene)]

// The search for a receipt names the crate that owns the byte order and the cut.
extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/value/src/byte_order_keys.rs"]
pub mod byte_order_keys;
#[path = "../../../rust/crates/value/src/lex_native.rs"]
pub mod lex_native;
#[path = "../../../rust/crates/value/src/algebra/cut.rs"]
pub mod algebra_cut;
pub mod algebra { pub use crate::algebra_cut as cut; }

#[path = "../../../rust/crates/fold-persisted/src/sections/addresses/receipt_place.rs"]
mod receipt_place;
#[path = "../../../rust/crates/blob/src/contract_step.rs"]
mod contract_step;
#[path = "../../../rust/crates/eval/src/run/column/calls_step.rs"]
mod calls_step;
#[path = "../../../rust/crates/log/src/keeper/directory_step.rs"]
mod directory_step;
#[path = "../../../rust/crates/value/src/end_order_step.rs"]
mod end_order_step;

mod laws;

fn main() {}
