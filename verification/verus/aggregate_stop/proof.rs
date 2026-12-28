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
#[path = "../../../rust/crates/storage-encoding/src/index_key/bound.rs"]
pub mod bound;
#[path = "../../../rust/crates/storage-encoding/src/index_key/span.rs"]
pub mod span;

pub mod index_key {
    pub use crate::bound::*;
    pub use crate::span::*;
}

#[path = "../../../rust/crates/query/src/sections/read/aggregate_stop.rs"]
pub mod aggregate_stop;

fn main() {}
