#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
mod big_endian;
#[path = "../../../rust/crates/value/src/canonical.rs"]
mod canonical;
#[path = "../../../rust/crates/value/src/framing.rs"]
mod framing;
#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/value/src/index_key/ordered.rs"]
mod ordered;
#[path = "../../../rust/crates/value/src/index_key/field.rs"]
mod field;
mod index_key { pub use crate::field::{signed_order, signed_spec, signed_words}; }
#[path = "../../../rust/crates/value/src/logical/time_unit.rs"]
mod time_unit;
mod logical { pub use crate::time_unit::TimeUnit; }
#[path = "../../../rust/crates/scalar/src/float_bits.rs"]
mod float_bits;
#[path = "../../../rust/crates/scalar/src/truth.rs"]
mod truth;
#[path = "../../../rust/crates/scalar/src/scalar_order.rs"]
mod scalar_order;
#[path = "../../../rust/crates/value/src/tree.rs"]
mod tree;
#[path = "../../../rust/crates/value/src/held.rs"]
mod held;
#[path = "../../../rust/crates/value/src/identity.rs"]
mod identity;
#[path = "../../../rust/crates/value/src/same_value.rs"]
mod same_value;
#[path = "../../../rust/crates/value/src/value/pairs.rs"]
mod pairs;
mod laws;

fn main() {}
