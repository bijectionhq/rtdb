#![feature(proc_macro_hygiene)]

// The mounted sources name the crate that owns the bits of a word.
extern crate self as rtdb_value;

extern crate self as rtdb_scalar;
extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/scalar/src/word_bits.rs"]
pub mod word_bits;

#[path = "../../../rust/crates/scalar/src/packed_bits.rs"]
pub mod packed_bits;

#[path = "../../../rust/crates/storage-encoding/src/field.rs"]
mod field;

#[path = "../../../rust/crates/format-keys/src/trie/filter_frame.rs"]
mod filter_frame;

#[path = "../../../rust/crates/format-keys/src/trie/filter_step.rs"]
mod filter_step;

mod laws;

fn main() {}
