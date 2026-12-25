//! Where one buffer of an Arrow message lies, and how many bytes it decodes to.
//!
//! A message states a buffer by an offset and a length, and a compressed one by the length of its content in front of it.
//! None of these numbers is trusted yet. `verification/verus/buffer_layout` mounts this file.

#![allow(unexpected_cfgs)]

use std::ops::Range;

use rtdb_value::field::{Misfit, span};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why the numbers of a buffer are no layout.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum LayoutFault {
    /// A number is negative or no `usize`.
    NotACount,
    /// The end of the buffer is no `usize`.
    Overflow,
    Outside,
    /// A compressed buffer is shorter than the length in front of its content.
    MissingPrefix,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> 0 <= stated <= usize::MAX,
    out matches Some(count) ==> count == stated,
))]
fn count(stated: i64) -> Option<usize> {
    match usize::try_from(stated) { Ok(count) => Some(count), Err(_) => None }
}

/// The place of a buffer in a message body of `body` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> 0 <= offset && 0 <= length && offset + length <= body,
    out matches Ok(place) ==> place.start == offset && place.end == offset + length,
))]
pub(super) fn placed(offset: i64, length: i64, body: usize) -> Result<Range<usize>, LayoutFault> {
    match (count(offset), count(length)) {
        (Some(start), Some(length)) => match span(start, length, body) {
            Ok(place) => Ok(place),
            Err(Misfit::Overflow) => Err(LayoutFault::Overflow),
            Err(Misfit::Outside) => Err(LayoutFault::Outside),
        },
        _ => Err(LayoutFault::NotACount),
    }
}

/// Whether the length of its content stands in front of a buffer of `length` bytes. An empty buffer has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> !compressed || length == 0 || length >= 8,
    out matches Ok(prefixed) ==> (prefixed <==> compressed && length != 0),
))]
pub(super) fn prefixed(length: usize, compressed: bool) -> Result<bool, LayoutFault> {
    if !compressed || length == 0 { return Ok(false); }
    if length < 8 { Err(LayoutFault::MissingPrefix) } else { Ok(true) }
}

/// The bytes that a buffer of `length` bytes decodes to, and whether a codec makes them. `stated` stands in front of the
/// content, and -1 says that the content is stored as it is.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires length >= 8,
    ensures
        out is Ok <==> -1 <= stated <= usize::MAX,
        out matches Ok((bytes, decompresses)) ==> bytes == (if stated == -1 { length - 8 } else { stated as int })
            && (decompresses <==> stated > 0),
))]
pub(super) fn content(length: usize, stated: i64) -> Result<(usize, bool), LayoutFault> {
    if stated == -1 { return Ok((length - 8, false)); }
    match count(stated) { Some(bytes) => Ok((bytes, bytes > 0)), None => Err(LayoutFault::NotACount) }
}

/// The bytes decoded after one more block, while they stay within the `expected` ones.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> decoded + block <= expected,
    out matches Some(next) ==> next == decoded + block,
))]
pub(super) fn decoded_after(decoded: usize, block: usize, expected: usize) -> Option<usize> {
    match decoded.checked_add(block) {
        Some(next) => if next <= expected { Some(next) } else { None },
        None => None,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_buffer_lies_whole_in_its_body() {
        assert_eq!((placed(8, 16, 24), placed(24, 0, 24)), (Ok(8..24), Ok(24..24)));
        assert_eq!((placed(8, 17, 24), placed(25, 0, 24)), (Err(LayoutFault::Outside), Err(LayoutFault::Outside)));
        assert_eq!((placed(-8, 16, 24), placed(8, -1, 24)), (Err(LayoutFault::NotACount), Err(LayoutFault::NotACount)));
    }

    #[test]
    fn a_compressed_buffer_states_the_length_of_its_content() {
        assert_eq!((prefixed(3, false), prefixed(0, true), prefixed(8, true)), (Ok(false), Ok(false), Ok(true)));
        assert_eq!(prefixed(7, true), Err(LayoutFault::MissingPrefix));
        assert_eq!((content(24, -1), content(24, 0), content(24, 100)), (Ok((16, false)), Ok((0, false)), Ok((100, true))));
        assert_eq!((content(24, -2), content(24, i64::MIN)), (Err(LayoutFault::NotACount), Err(LayoutFault::NotACount)));
    }

    #[test]
    fn blocks_decode_to_no_more_than_the_stated_length() {
        assert_eq!((decoded_after(4, 4, 8), decoded_after(4, 5, 8)), (Some(8), None));
        assert_eq!(decoded_after(usize::MAX, 1, usize::MAX), None);
    }
}
