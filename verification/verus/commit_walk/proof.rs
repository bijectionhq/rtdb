#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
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
pub mod index_key { pub use crate::span::*; }

#[path = "../../../rust/crates/storage-encoding/src/algebra/cut.rs"]
pub mod algebra_cut;
pub mod algebra { pub use crate::algebra_cut as cut; }

#[path = "../../../rust/crates/index-witness/src/cover.rs"]
mod cover;

#[path = "../../../rust/crates/index-witness/src/count.rs"]
mod count;

#[path = "../../../rust/crates/index-witness/src/written.rs"]
mod written;

mod laws;

fn main() {}
