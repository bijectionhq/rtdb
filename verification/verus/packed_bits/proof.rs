#![feature(proc_macro_hygiene)]

// The mounted sources name the crate that owns the bits of a word.
extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/word_bits.rs"]
pub mod word_bits;

#[path = "../../../rust/crates/format/src/packed_bits.rs"]
mod packed_bits;

#[path = "../../../rust/crates/format/src/field.rs"]
mod field;

#[path = "../../../rust/crates/format/src/trie/filter_frame.rs"]
mod filter_frame;

#[path = "../../../rust/crates/format/src/trie/filter_step.rs"]
mod filter_step;

mod laws;

fn main() {}
