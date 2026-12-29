#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_index;
extern crate self as rtdb_index_witness;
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
#[path = "../../../rust/crates/storage-encoding/src/index_key/span.rs"]
pub mod span;
#[path = "../../../rust/crates/storage-encoding/src/algebra/cut.rs"]
pub mod algebra_cut;
#[path = "../../../rust/crates/storage-encoding/src/algebra/heap.rs"]
pub mod algebra_heap;
#[path = "../../../rust/crates/index-witness/src/count.rs"]
mod count;
#[path = "../../../rust/crates/index-witness/src/written.rs"]
mod written;
#[path = "../../../rust/crates/index-witness/src/cover.rs"]
pub mod cover;
#[path = "../../../rust/crates/index/src/spatial/leaf_range.rs"]
pub mod leaf_range;
#[path = "../../../rust/crates/query/src/sections/ordered_merge/selection.rs"]
pub mod selection;
#[path = "../../../rust/crates/query/src/sections/ordered_merge/page.rs"]
pub mod page;
#[path = "../../../rust/crates/query/src/sections/ordered_merge/observed.rs"]
pub mod observed;
#[path = "../../../rust/crates/query/src/sections/page_note.rs"]
pub mod page_note;

pub mod index_key {
    pub use crate::bound::*;
    pub use crate::span::*;
}
pub mod algebra {
    pub use crate::algebra_cut as cut;
    pub use crate::algebra_heap as heap;
}
pub mod spatial { pub use crate::leaf_range::*; }
mod sections {
    pub(crate) mod ordered_merge {
        pub(crate) use crate::{observed, page, selection};
    }
}
pub use cover::{clipped, covers};

mod laws;

fn main() {}
