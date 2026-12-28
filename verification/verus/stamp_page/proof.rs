#![feature(proc_macro_hygiene)]

// The mounted sources name the crate that owns the number codec and the bits of a word.
extern crate self as rtdb_value;

extern crate self as rtdb_scalar;
extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/scalar/src/varint.rs"]
pub mod varint;
#[path = "../../../rust/crates/scalar/src/word_bits.rs"]
pub mod word_bits;
#[path = "../../../rust/crates/storage-encoding/src/field.rs"]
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
    pub(crate) use crate::code_frame::{Misread as Unpacked, all_narrow, one_reading_of_codes, pack, packs, unpack};
    pub(crate) use crate::page_codes::{ROWS, a_page_has_one_reading, code_rows, coded, gap, rows_of, wrapped};
}

use vstd::prelude::*;

verus! {

/// M59. Read exactly the rows this writer emitted and leave the following page untouched.
fn stamp_readback(rows: &[i64], tail: &[u8], ordered: bool)
    requires 1 <= rows@.len() <= 128, ordered ==> directory::ascends(rows@),
{
    let mut bytes = Vec::new();
    let entry = page::write_page(&mut bytes, rows);
    let stands = entry.stands(rows.len(), 0, ordered, None);
    assert(stands);
    let ghost data = bytes@;
    field::put(&mut bytes, tail);
    proof {
        assert(data.skip(0) =~= data);
        let codes = choose|codes: Seq<u64>| page::stores(data, rows@, entry, codes);
        assert(page::stores(data, rows@, entry, codes) && bytes@ == data + tail@);
        assert(page::written(bytes@, rows@, entry, tail@));
    }
    let mut input = bytes.as_slice();
    let opened = page::read_page(&mut input, &entry, rows.len(), ordered);
    assert(opened matches Ok(decoded) && decoded@.take(rows@.len() as int) == rows@);
    assert(input@ == tail@);
}

}

fn main() {}
