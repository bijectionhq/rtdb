#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;
extern crate self as rtdb_typed_model;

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

#[path = "../../../rust/crates/storage-encoding/src/algebra/cut.rs"]
pub mod algebra_cut;
pub mod algebra { pub use crate::algebra_cut as cut; }

#[path = "../../../rust/crates/storage-encoding/src/key_span.rs"]
pub mod key_span;
#[path = "../../../rust/crates/query/src/sections/key_walk.rs"]
pub mod key_walk;
#[path = "../../../rust/crates/storage-encoding/src/primary_order.rs"]
pub mod primary_order;
#[path = "../../../rust/crates/query/src/sections/read/window_rows.rs"]
pub mod window_rows;

pub(crate) mod read {
    pub(crate) use crate::primary_order::primary_cmp;
}

fn main() {}
