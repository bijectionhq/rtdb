#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/format-keys/src/trie_place.rs"]
mod trie_place;
#[path = "../../../rust/crates/format-keys/src/key_number.rs"]
mod key_number;
#[path = "../../../rust/crates/format-keys/src/table_name.rs"]
mod table_name;

mod laws;

fn main() {}
