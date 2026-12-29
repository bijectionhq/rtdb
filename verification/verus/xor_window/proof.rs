#![feature(proc_macro_hygiene)]

// The mounted sources name the crate that owns the bits of a word.
extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/word_bits.rs"]
pub mod word_bits;

#[path = "../../../rust/crates/format/src/float_xor/window_step.rs"]
mod window_step;

#[path = "../../../rust/crates/format/src/float_xor/bit_stream.rs"]
mod bit_stream;

#[path = "../../../rust/crates/format/src/float_xor/value_stream.rs"]
mod value_stream;

mod laws;

fn main() {}
