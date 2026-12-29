#![feature(proc_macro_hygiene)]

extern crate self as rtdb_scalar;
#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
pub mod byte_order_keys;

#[path = "../../../rust/crates/format/src/trie/insert_step.rs"]
mod insert_step;
#[path = "../../../rust/crates/format/src/trie/leaf_merge_step.rs"]
mod leaf_merge_step;
#[path = "../../../rust/crates/format/src/trie/leaf_sort_step.rs"]
mod leaf_sort_step;
#[path = "../../../rust/crates/format/src/trie/leaf_split_step.rs"]
mod leaf_split_step;
#[path = "../../../rust/crates/format/src/trie/partition_step.rs"]
mod partition_step;
#[path = "../../../rust/crates/format/src/trie/walk_step.rs"]
mod walk_step;
#[path = "../../../rust/crates/format/src/trie/laws.rs"]
mod laws;

fn main() {}
