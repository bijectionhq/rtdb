#![feature(proc_macro_hygiene)]

// The mounted sources name the crates that own the filter, the bits of a word and the comparison of digests.
extern crate self as rtdb_format;
extern crate self as rtdb_unit_store;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/word_bits.rs"]
pub mod word_bits;

#[path = "../../../rust/crates/value/src/field.rs"]
pub mod field;

#[path = "../../../rust/crates/format/src/packed_bits.rs"]
pub mod packed_bits;

#[path = "../../../rust/crates/format/src/trie/filter_frame.rs"]
pub mod filter_frame;

#[path = "../../../rust/crates/format/src/trie/filter_step.rs"]
pub mod filter_step;

pub mod timeseries {
    pub use crate::packed_bits::PackedBits;
}

pub mod trie {
    pub use crate::filter_frame::bits_for;
    pub use crate::filter_step::{admits, admits_entry, mark_entry};
}

#[path = "../../../rust/crates/unit-store/src/digest_step.rs"]
pub mod digest_step;

#[path = "../../../rust/crates/erase-ledger/src/closed_units/pages.rs"]
mod pages;

#[path = "../../../rust/crates/erase-ledger/src/closed_units/runs.rs"]
mod runs;

mod laws;

fn main() {}
