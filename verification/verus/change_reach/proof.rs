#![feature(proc_macro_hygiene)]

extern crate self as rtdb_schema;

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/truth.rs"]
pub mod truth;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;

#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
pub mod byte_order_keys;
#[path = "../../../rust/crates/scalar/src/lex_native.rs"]
pub mod lex_native;

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
pub mod big_endian;

#[path = "../../../rust/crates/scalar/src/float_bits.rs"]
pub mod float_bits;

#[path = "../../../rust/crates/storage-encoding/src/signed_word.rs"]
pub mod signed_word;

#[path = "../../../rust/crates/storage-encoding/src/index_key/bound.rs"]
pub mod bound;

#[path = "../../../rust/crates/storage-encoding/src/index_key/ordered.rs"]
pub mod ordered;

#[path = "../../../rust/crates/storage-encoding/src/index_key/field.rs"]
pub mod field;

#[path = "../../../rust/crates/storage-encoding/src/index_key/component.rs"]
pub mod component;
pub mod index_key {
    pub use crate::component::{component_is_its_form, component_of, component_read_back, split_ordered_component};
    pub use crate::bound::*;
    pub use crate::field::{split_extends, words_split};
    pub use crate::ordered::*;

    pub type KeyRange = (Vec<u8>, Vec<u8>);
}

#[path = "../../../rust/crates/storage-encoding/src/row_key/key.rs"]
pub mod row_key;

#[path = "../../../rust/crates/typed-index/src/seek/posting.rs"]
pub mod posting;

#[path = "../../../rust/crates/storage-encoding/src/key_span.rs"]
pub mod key_span;

#[path = "../../../rust/crates/schema/src/model/model_step.rs"]
mod model_step;

#[path = "../../../rust/crates/schema/src/model/primary_key.rs"]
pub mod primary_key;
pub mod model { pub(crate) use crate::primary_key::encode_row_key; }

#[path = "../../../rust/crates/bounds/src/bound/addresses.rs"]
pub mod addresses;

#[path = "../../../rust/crates/typed-index/src/seek/keys.rs"]
pub mod keys;

#[path = "../../../rust/crates/typed-index/src/seek/row_postings.rs"]
pub mod row_postings;

/// The operators `term.rs` matches. Its exhaustive matches compile against this declaration and the crate's.
pub mod filter {
    use vstd::prelude::*;

    verus! {
    #[derive(Clone, Copy)]
    pub enum Compare { Eq, Ne, Lt, Le, Gt, Ge }
    }
}

#[path = "../../../rust/crates/read/src/filter/term.rs"]
pub mod term;

#[path = "../../../rust/crates/typed-index/src/seek/reach.rs"]
pub mod reach;

mod laws;

fn main() {}
