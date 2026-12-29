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

#[path = "../../../rust/crates/storage-encoding/src/index_key/order.rs"]
pub mod order;

#[path = "../../../rust/crates/storage-encoding/src/index_key/comparison.rs"]
pub mod comparison;

pub mod index_key {
    pub use crate::bound::*;
}

#[path = "../../../rust/crates/query/src/sections/ordered_merge/selection.rs"]
mod production;
#[path = "../../../rust/crates/query/src/sections/ordered_merge/candidate.rs"]
mod candidate;
use production as selection;

#[path = "../../../rust/crates/storage-encoding/src/ordered_merge/page.rs"]
mod page;

#[path = "../../../rust/crates/query/src/sections/ordered_merge/observed.rs"]
mod observed;

#[path = "../../../rust/crates/storage-encoding/src/ordered_merge/position.rs"]
mod position;

#[path = "../../../rust/crates/query/src/sections/ordered_merge/page.rs"]
mod range_page;

mod keys;
mod laws;

#[path = "../../../rust/crates/storage-encoding/src/algebra/heap.rs"]
pub mod algebra_heap;
pub mod algebra { pub use crate::algebra_heap as heap; }

mod sections {
    pub(crate) mod ordered_merge {
        pub(crate) use crate::range_page as page;
        pub(crate) use crate::production as selection;
    }
}

fn main() {}
