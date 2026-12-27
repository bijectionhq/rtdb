#![feature(proc_macro_hygiene)]

// The mounted source names the crate that owns the bits of a word.
extern crate self as rtdb_value;
extern crate self as rtdb_blob;

#[path = "../../../rust/crates/blob/src/object/walked.rs"]
mod walked;
pub use walked::Walked;

#[path = "../../../rust/crates/scalar/src/word_bits.rs"]
pub mod word_bits;

#[path = "../../../rust/crates/erasure/src/passes/collection/root_names/number_set.rs"]
mod number_set;

mod laws;

fn main() {}
