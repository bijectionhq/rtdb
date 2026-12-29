// What a reader of a file at hand relies on.

use crate::file_block::{page_after, FileBlock};
use vstd::prelude::*;

verus! {

/// A block whose region is inside a file is cut from it without another check, and its two parts leave no gap.
fn a_block_is_cut_from_its_file(file: &[u8], start: u64, metadata: u64, body: u64, data_end: u64)
    requires data_end <= file@.len(),
{
    let entry = FileBlock::new(start, metadata, body, 0..data_end);
    if let Some(stored) = &entry {
        let block = *stored;
        let places = block.within(file.len());
        assert(places is Some);
        if let Some((header, rest)) = places {
            let front = &file[header.start..header.end];
            let back = &file[rest.start..rest.end];
            assert(front@.len() == metadata && back@.len() == body);
            assert(front@ + back@ =~= file@.subrange(start as int, start + metadata + body));
        }
    }
}

/// Pages that were taken one after another share no byte.
fn pages_do_not_overlap(start: u64, first: core::ops::Range<u64>, second: core::ops::Range<u64>) {
    if let Some(end) = page_after(start, &first) {
        if let Some(_) = page_after(end, &second) {
            assert(start <= first.start && first.end <= second.start);
        }
    }
}

}
