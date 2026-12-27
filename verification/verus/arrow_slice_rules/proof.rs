#![feature(proc_macro_hygiene)]

// The mounted bitmap names the crate that owns the bits of a word.
extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/sequence.rs"]
pub mod sequence;

#[path = "../../../rust/crates/scalar/src/word_bits.rs"]
pub mod word_bits;

#[path = "../../../rust/crates/scalar/src/packed_bits.rs"]
pub mod packed_bits;

#[path = "../../../rust/crates/format/src/ipc/slice_rules.rs"]
mod slice_rules;

mod laws;

fn main() {}
