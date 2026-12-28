#![feature(proc_macro_hygiene)]

// The mounted source names the crate that owns the number codec and the bits of a word.
extern crate self as rtdb_value;

extern crate self as rtdb_scalar;
extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/scalar/src/word_bits.rs"]
pub mod word_bits;

#[path = "../../../rust/crates/format/src/series_pack/page_codes.rs"]
mod page_codes;

#[path = "../../../rust/crates/format/src/series_pack/bit_lanes.rs"]
mod bit_lanes;

#[path = "../../../rust/crates/format/src/series_pack/code_frame.rs"]
mod code_frame;

#[path = "../../../rust/crates/format/src/series_pack/float_frame.rs"]
mod float_frame;

#[path = "../../../rust/crates/format/src/series_pack/stream.rs"]
mod stream;

#[path = "../../../rust/crates/storage-encoding/src/field.rs"]
mod field;

#[path = "../../../rust/crates/scalar/src/varint.rs"]
pub mod varint;

mod laws;

fn main() {}
