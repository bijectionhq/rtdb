#![feature(proc_macro_hygiene)]

extern crate self as rtdb_typed;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/big_endian.rs"]
pub mod big_endian;
#[path = "../../../rust/crates/value/src/float_bits.rs"]
pub mod float_bits;
#[path = "../../../rust/crates/value/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/value/src/signed_bytes.rs"]
pub mod signed_bytes;
#[path = "../../../rust/crates/value/src/text_order.rs"]
pub mod text_order;

/// The shipped `Value` as `stored_values` declares it. The files here name every variant and every field, so they compile
/// against this declaration and the crate's only while both have the same.
#[path = "../stored_values/messages.rs"]
mod messages;
pub mod model { pub use crate::messages::model::*; }

#[path = "../../../rust/crates/typed/src/count_contributors/frame.rs"]
mod frame;
#[path = "../../../rust/crates/typed/src/count_contributors/value_bytes.rs"]
mod value_bytes;

mod laws;

fn main() {}
