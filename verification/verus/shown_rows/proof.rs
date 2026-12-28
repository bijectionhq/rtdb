#![feature(proc_macro_hygiene)]

// The mounted sources name the crate that owns the byte ordering.
extern crate self as rtdb_value;
extern crate self as rtdb_typed_model;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
pub mod byte_order_keys;
#[path = "../../../rust/crates/scalar/src/comparison.rs"]
pub mod comparison;
#[path = "../../../rust/crates/typed-model/src/query/tuple_expr/shown.rs"]
pub mod shown;

mod laws;

fn main() {}
