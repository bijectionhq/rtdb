//! The lengths of a peer frame: four bytes that state the rest, two that state the protocol name, the name and the body.
//!
//! `verification/verus/w24_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The length that a frame states: its header, its protocol name and its body.
pub open spec fn framed(protocol: int, body: int) -> int { 2 + protocol + body }

/// A frame holds its header, and no more than the limit.
pub open spec fn admitted(total: int, limit: int) -> bool { 2 <= total <= limit }

/// The length that the two bytes of a header state, the higher one first.
pub open spec fn stated(high: u8, low: u8) -> int { high * 256 + low }

}

/// The length that a frame states, unless it passes the limit or four bytes do not hold it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(total) ==> total == framed(protocol as int, body as int) && total <= limit,
    out is None ==> framed(protocol as int, body as int) > limit || framed(protocol as int, body as int) > u32::MAX,
))]
pub(crate) fn framed_bytes(protocol: usize, body: usize, limit: usize) -> Option<u32> {
    if limit < 2 || protocol > limit - 2 {
        return None;
    }
    if body > limit - 2 - protocol {
        return None;
    }
    let total = 2 + protocol + body;
    if total > u32::MAX as usize { None } else { Some(total as u32) }
}

/// The two bytes that state the length of a protocol name, unless they do not hold it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(bytes) ==> stated(bytes.0, bytes.1) == protocol,
    out is None ==> protocol > u16::MAX,
))]
pub(crate) fn protocol_header(protocol: usize) -> Option<(u8, u8)> {
    if protocol > 65_535 {
        None
    } else {
        Some(((protocol / 256) as u8, (protocol % 256) as u8))
    }
}

/// Whether a reader takes a frame of the length that a peer states, before it makes room for one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == admitted(total as int, limit as int)))]
pub(crate) fn length_admitted(total: u32, limit: usize) -> bool {
    total >= 2 && total as usize <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == stated(high, low)))]
fn stated_protocol(high: u8, low: u8) -> usize {
    high as usize * 256 + low as usize
}

/// Where the protocol name of a frame ends, unless the frame ends before that.
#[allow(clippy::indexing_slicing, reason = "The frame holds the two bytes of its header.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(end) ==> 2 <= bytes@.len() && end == 2 + stated(bytes@[0], bytes@[1]) && end <= bytes@.len(),
    out is None ==> bytes@.len() < 2 || 2 + stated(bytes@[0], bytes@[1]) > bytes@.len(),
))]
pub(crate) fn protocol_end(bytes: &[u8]) -> Option<usize> {
    if bytes.len() < 2 {
        return None;
    }
    let protocol = stated_protocol(bytes[0], bytes[1]);
    if protocol > bytes.len() - 2 { None } else { Some(2 + protocol) }
}

#[allow(clippy::indexing_slicing, reason = "The lengths agree and the loop stops at the common bound.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (told@ =~= expected@)))]
pub(crate) fn same_protocol(told: &[u8], expected: &[u8]) -> bool {
    if told.len() != expected.len() {
        return false;
    }
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= told.len(),
            told.len() == expected.len(),
            forall|j: int| 0 <= j < i ==> #[trigger] told@[j] == expected@[j],
        decreases told.len() - i,
    ))]
    while i < told.len() {
        if told[i] != expected[i] {
            return false;
        }
        i += 1;
    }
    true
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_frame_states_its_lengths_in_network_order_and_never_past_its_end() {
    assert_eq!(framed_bytes(3, 5, 10), Some(10));
    assert_eq!(framed_bytes(3, 6, 10), None);
    assert_eq!(framed_bytes(usize::MAX, usize::MAX, 10), None);
    for length in [0u16, 1, 255, 256, u16::MAX] {
        let [high, low] = length.to_be_bytes();
        assert_eq!(protocol_header(usize::from(length)), Some((high, low)));
    }
    assert_eq!(protocol_header(65_536), None);
    assert!(!length_admitted(1, 10) && length_admitted(2, 10) && length_admitted(10, 10) && !length_admitted(11, 10));
    assert_eq!(protocol_end(&[0]), None);
    assert_eq!(protocol_end(&[0, 2, b'a']), None);
    assert_eq!(protocol_end(&[0, 1, b'a', b'b']), Some(3));
    assert_eq!(protocol_end(&[1, 0, b'a']), None);
}
