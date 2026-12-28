#![feature(proc_macro_hygiene)]

extern crate self as rtdb_schema;

extern crate self as rtdb_value;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
pub mod big_endian;
#[path = "../../../rust/crates/scalar/src/float_bits.rs"]
pub mod float_bits;
#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/scalar/src/signed_bytes.rs"]
pub mod signed_bytes;
#[path = "../../../rust/crates/scalar/src/text_order.rs"]
pub mod text_order;

#[path = "model.rs"]
pub mod model;

#[path = "../../../rust/crates/typed-model/src/count_contributors/frame.rs"]
mod frame;
#[path = "../../../rust/crates/typed-model/src/count_contributors/value_bytes.rs"]
mod value_bytes;

mod laws;

fn main() {}
