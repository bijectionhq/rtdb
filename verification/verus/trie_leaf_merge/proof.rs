#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/format/src/trie/leaf_merge_step.rs"]
mod leaf_merge_step;
#[path = "../../../rust/crates/format/src/trie/leaf_sort_step.rs"]
mod leaf_sort_step;
#[path = "../../../rust/crates/format/src/trie/leaf_find_step.rs"]
mod leaf_find_step;

mod laws;

fn main() {}
