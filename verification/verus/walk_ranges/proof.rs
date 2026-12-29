#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;
extern crate self as rtdb_read;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
pub mod byte_order_keys;
#[path = "../../../rust/crates/scalar/src/lex_native.rs"]
pub mod lex_native;
#[path = "../../../rust/crates/storage-encoding/src/index_key/bound.rs"]
pub mod bound;

pub mod index_key {
    pub use crate::bound::*;
}

#[path = "../../../rust/crates/storage-encoding/src/key_span.rs"]
pub mod key_span;
#[path = "../../../rust/crates/query/src/sections/key_walk.rs"]
pub mod key_walk;
mod sections {
    pub(crate) use crate::key_walk;
}
#[path = "../../../rust/crates/query/src/sections/read/walk_ranges.rs"]
pub mod walk_ranges;

fn main() {}
