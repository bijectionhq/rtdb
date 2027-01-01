#![feature(proc_macro_hygiene)]

// Mounted sources name the crate that owns the byte order.
extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;
extern crate self as rtdb_format;

pub mod id {
    #[derive(Copy, Clone)]
    pub struct Iid(pub [u8; 16]);
}

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;

#[path = "../../../rust/crates/scalar/src/big_endian_128.rs"]
pub mod big_endian_128;

#[path = "../../../rust/crates/format/src/iid_native.rs"]
mod iid_native;

#[path = "../../../rust/crates/format/src/iid_block.rs"]
pub mod iid_block;

#[path = "../../../rust/crates/format/src/trie/partition_step.rs"]
mod partition_step;

// The production source names the digits by the module that owns the trie.
mod trie {
    pub(crate) use crate::partition_step;
}

#[path = "../../../rust/crates/format/src/iid_bounds.rs"]
pub mod iid_bounds;

#[path = "../../../rust/crates/format/src/page_walk.rs"]
pub mod page_walk;

#[path = "../../../rust/crates/format/src/page_ids.rs"]
pub mod page_ids;

#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/file_choice.rs"]
pub mod file_choice;

mod laws;

#[path = "../../../rust/crates/storage-encoding/src/algebra/cut.rs"]
pub mod algebra_cut;
pub mod algebra { pub use crate::algebra_cut as cut; }

fn main() {}
