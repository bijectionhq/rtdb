#![feature(proc_macro_hygiene)]

// The mounted sources name the crate that owns the number codec and the bits of a word.
extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/varint.rs"]
pub mod varint;
#[path = "../../../rust/crates/value/src/word_bits.rs"]
pub mod word_bits;
#[path = "../../../rust/crates/format/src/field.rs"]
mod field;
#[path = "../../../rust/crates/format/src/series_pack/bit_lanes.rs"]
mod bit_lanes;
#[path = "../../../rust/crates/format/src/series_pack/code_frame.rs"]
mod code_frame;
#[path = "../../../rust/crates/format/src/series_pack/page_codes.rs"]
mod page_codes;
#[path = "../../../rust/crates/format/src/dod/directory.rs"]
mod directory;
#[path = "../../../rust/crates/format/src/dod/page.rs"]
mod page;

// The name under which the crate gives out the codes of a page.
mod series_pack {
    pub(crate) use crate::code_frame::{Misread as Unpacked, packs, unpack};
    pub(crate) use crate::page_codes::{ROWS, coded, gap, rows_of, wrapped};
}

mod laws;

fn main() {}
