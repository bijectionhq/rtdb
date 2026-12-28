#![feature(proc_macro_hygiene)]

// The mounted bitmap names the crate that owns the bits of a word.
extern crate self as rtdb_value;

extern crate self as rtdb_scalar;
extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/storage-encoding/src/sequence.rs"]
pub mod sequence;

#[path = "../../../rust/crates/scalar/src/word_bits.rs"]
pub mod word_bits;

#[path = "../../../rust/crates/scalar/src/packed_bits.rs"]
pub mod packed_bits;

#[path = "../../../rust/crates/ipc/src/slice_rules.rs"]
mod slice_rules;

#[path = "../../../rust/crates/format/src/batch_ipc/slice_step.rs"]
mod slice_step;

mod laws;

fn main() {}
