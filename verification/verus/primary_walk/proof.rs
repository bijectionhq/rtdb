#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/lex.rs"]
pub mod lex;

#[path = "../../../rust/crates/value/src/byte_order_keys.rs"]
pub mod byte_order_keys;
#[path = "../../../rust/crates/value/src/lex_native.rs"]
pub mod lex_native;

#[path = "../../../rust/crates/value/src/truth.rs"]
pub mod truth;

#[path = "../../../rust/crates/value/src/float_bits.rs"]
pub mod float_bits;

#[path = "../../../rust/crates/value/src/scalar_order.rs"]
pub mod scalar_order;

#[path = "../../../rust/crates/value/src/flat_truth.rs"]
pub mod flat_truth;

#[path = "../../../rust/crates/value/src/index_key/bound.rs"]
pub mod bound;

pub mod index_key { pub use crate::bound::*; }

#[path = "../../../rust/crates/format/src/key_bound.rs"]
pub mod key_bound;

#[path = "../../../rust/crates/typed/src/key_walk.rs"]
pub mod key_walk;

#[path = "../../../rust/crates/typed/src/primary_order.rs"]
pub mod primary_order;

mod page_statement;

mod laws;

fn main() {}
