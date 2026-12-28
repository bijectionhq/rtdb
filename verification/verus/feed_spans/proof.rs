#![feature(proc_macro_hygiene)]

extern crate self as rtdb_format;
extern crate self as rtdb_value;

extern crate self as rtdb_scalar;
extern crate self as rtdb_storage_encoding;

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
#[path = "../../../rust/crates/scalar/src/float_bits.rs"]
pub mod float_bits;
#[path = "../../../rust/crates/scalar/src/scalar_order.rs"]
pub mod scalar_order;
#[path = "../../../rust/crates/storage-encoding/src/flat_truth.rs"]
pub mod flat_truth;
#[path = "../../../rust/crates/format/src/key_bound.rs"]
pub mod key_bound;
#[path = "../../../rust/crates/storage-encoding/src/index_key/ordered.rs"]
pub mod ordered;
#[path = "../../../rust/crates/storage-encoding/src/index_key/field.rs"]
pub mod field;
#[path = "../../../rust/crates/storage-encoding/src/index_key/span.rs"]
pub mod span;
#[path = "../../../rust/crates/storage-encoding/src/id/placed.rs"]
pub mod placed;
#[path = "../../../rust/crates/storage-encoding/src/id/iid.rs"]
pub mod iid;
#[path = "../../../rust/crates/storage-encoding/src/algebra/cut.rs"]
pub mod cut;

pub mod id { pub use crate::iid::Iid; }
pub mod algebra { pub use crate::cut; }
pub mod index_key {
    pub use crate::field::words_split;
    pub use crate::span::{KeySpan, ends_above};
}

mod persisted;

#[path = "../../../rust/crates/storage-encoding/src/signed_word.rs"]
mod signed_word;

fn main() {}
