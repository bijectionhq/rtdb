//! The length before each part of an unborn receipt, and where the receipt ends.
//!
//! `verification/verus/w39_c09_steps` mounts this file and `rust/crates/frame-evidence` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::field;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The length that two bytes say, the more significant one first.
pub(super) open spec fn length(high: u8, low: u8) -> int { high * 256 + low }

}

/// The two bytes before a part of `count` bytes. Every part of a receipt has a length that fits them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures count <= 65535 ==> length(out@[0], out@[1]) == count))]
fn length_bytes(count: usize) -> [u8; 2] {
    let short = count as u16;
    [(short / 256) as u8, (short % 256) as u8]
}

/// How many bytes the part behind these two has.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == length(high, low)))]
fn length_of(high: u8, low: u8) -> usize {
    high as usize * 256 + low as usize
}

/// Each name and feed key fits the two-byte length field.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    final(out)@.len() == old(out)@.len() + 2 + part@.len(),
    final(out)@.take(old(out)@.len() as int) == old(out)@,
    final(out)@.skip((old(out)@.len() + 2) as int) == part@,
    part@.len() <= 65535 ==>
        length(final(out)@[old(out)@.len() as int], final(out)@[(old(out)@.len() + 1) as int]) == part@.len(),
))]
pub(super) fn put(out: &mut Vec<u8>, part: &[u8]) {
    out.extend_from_slice(&length_bytes(part.len()));
    out.extend_from_slice(part);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(out@.take(old(out)@.len() as int) =~= old(out)@);
        assert(out@.skip((old(out)@.len() + 2) as int) =~= part@);
    }
}

/// A complete prefix is consumed even if the body is truncated.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    ({
        let input = (*old(rest))@;
        let left = (*final(rest))@;
        if input.len() < 2 {
            out is None && left == input
        } else {
            let body = input.skip(2);
            let width = length(input[0], input[1]);
            match out {
                Some(part) => field::taken(body, width) == Some((part@, left)),
                None => body.len() < width && left == body,
            }
        }
    }),
))]
pub(super) fn counted<'a>(rest: &mut &'a [u8]) -> Option<&'a [u8]> {
    let prefix = match field::array::<2>(rest) {
        Some(prefix) => prefix,
        None => return None,
    };
    field::take(rest, length_of(prefix[0], prefix[1]))
}

/// Whether a receipt ends where its last part ends. Anything behind that makes it no receipt.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> left == 0))]
pub(super) fn is_whole(left: usize) -> bool {
    left == 0
}
