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

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
pub mod big_endian;

#[path = "../../../rust/crates/scalar/src/truth.rs"]
pub mod truth;

#[path = "../../../rust/crates/storage-encoding/src/index_key/bound.rs"]
pub mod bound;

#[path = "../../../rust/crates/storage-encoding/src/index_key/ordered.rs"]
pub mod ordered;

#[path = "../../../rust/crates/storage-encoding/src/index_key/field.rs"]
pub mod field;

#[path = "../../../rust/crates/storage-encoding/src/index_key/comparison.rs"]
pub mod comparison;

#[path = "../../../rust/crates/storage-encoding/src/index_key/cut.rs"]
pub mod cut;

pub mod index_key {
    pub use crate::bound::*;
    pub use crate::comparison::*;
    pub use crate::cut::*;
    pub use crate::field::*;
    pub use crate::ordered::*;

    pub type KeyRange = (Vec<u8>, Vec<u8>);
}

#[path = "../../../rust/crates/storage-encoding/src/key_span.rs"]
pub mod key_span;
#[path = "../../../rust/crates/query/src/sections/key_walk.rs"]
pub mod key_walk;
mod sections {
    pub(crate) use crate::key_walk;
}

#[path = "../../../rust/crates/query/src/sections/index_seek/window.rs"]
pub mod window;

#[path = "../../../rust/crates/storage-encoding/src/signed_word.rs"]
mod signed_word;

fn main() {}
