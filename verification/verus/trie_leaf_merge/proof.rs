#![feature(proc_macro_hygiene)]

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/format/src/trie/leaf_merge_step.rs"]
mod leaf_merge_step;
#[path = "../../../rust/crates/format/src/trie/leaf_sort_step.rs"]
mod leaf_sort_step;
#[path = "../../../rust/crates/format/src/trie/leaf_find_step.rs"]
mod leaf_find_step;

#[path = "../../../rust/crates/format/src/trie/laws.rs"]
mod laws;

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;
#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
pub mod byte_order_keys;
#[path = "../../../rust/crates/storage-encoding/src/algebra/cut.rs"]
pub mod algebra_cut;
pub mod algebra { pub use crate::algebra_cut as cut; }

fn main() {}
