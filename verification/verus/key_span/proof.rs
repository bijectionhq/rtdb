#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;

#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
pub mod byte_order_keys;
#[path = "../../../rust/crates/scalar/src/lex_native.rs"]
pub mod lex_native;

#[path = "../../../rust/crates/storage-encoding/src/index_key/span.rs"]
pub mod span;

#[path = "../../../rust/crates/fold-persisted/src/meta/key_bounds.rs"]
mod key_bounds;

mod laws;

fn main() {}
