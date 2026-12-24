// What a reader of a buffer relies on.

use crate::buffer_layout::{content, decoded_after, placed, prefixed};
use vstd::prelude::*;

verus! {

/// The length in front of a compressed buffer and the content behind it are cut from the body without another check, and
/// content that is stored as it is has the length that the layout says.
fn a_buffer_is_cut_from_its_body(body: &[u8], offset: i64, length: i64, stated: i64) {
    if let Ok(place) = placed(offset, length, body.len()) {
        let held = place.end - place.start;
        if let Ok(true) = prefixed(held, true) {
            let prefix = &body[place.start..place.start + 8];
            let rest = &body[place.start + 8..place.end];
            assert(prefix@ + rest@ =~= body@.subrange(offset as int, offset + length));
            if let Ok((bytes, false)) = content(held, stated) {
                assert(bytes == rest@.len() || bytes == 0);
            }
        }
    }
}

/// Blocks are taken only while they fit, so whatever the frame holds, no more than the stated bytes are counted.
fn blocks_stay_within_the_stated_length(first: usize, second: usize, expected: usize) {
    if let Some(held) = decoded_after(0, first, expected) {
        if let Some(both) = decoded_after(held, second, expected) {
            assert(both == first + second && both <= expected);
        } else {
            assert(first + second > expected);
        }
    }
}

}
