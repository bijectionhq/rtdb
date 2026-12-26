//! The layouts of an encoded location: the tag of each, the accuracy that one may state, and the order of its parts.
//!
//! `verification/verus/w27_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What stands behind the tag of an encoded location.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Layout {
    /// A geometry.
    Geometry,
    /// An observed point without an accuracy.
    Position,
    /// The accuracy of an observed point, and the point.
    Measured,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn tag_of(layout: Layout) -> u8 {
    match layout {
        Layout::Geometry => 0,
        Layout::Position => 1,
        Layout::Measured => 2,
    }
}

/// Whether the sign bit of a binary64 number is set.
pub(super) open spec fn is_signed(bits: u64) -> bool { bits >= 0x8000_0000_0000_0000 }

/// The bits of a binary64 number without its sign.
pub(super) open spec fn magnitude(bits: u64) -> int {
    if is_signed(bits) { bits - 0x8000_0000_0000_0000 } else { bits as int }
}

/// A number below infinity that is not below zero. Both zeros are such numbers.
pub(super) open spec fn is_distance(bits: u64) -> bool {
    magnitude(bits) < 0x7ff0_0000_0000_0000 && (is_signed(bits) ==> magnitude(bits) == 0)
}

pub(super) open spec fn encoded(layout: Layout, accuracy: Seq<u8>, payload: Seq<u8>) -> Seq<u8> {
    seq![tag_of(layout)] + accuracy + payload
}

}

/// The layout that a tag names, if it names one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(layout) ==> tag_of(layout) == tag,
    out is None ==> tag > 2,
))]
pub(super) fn layout(tag: u8) -> Option<Layout> {
    match tag {
        0 => Some(Layout::Geometry),
        1 => Some(Layout::Position),
        2 => Some(Layout::Measured),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == tag_of(layout)))]
fn tag(layout: Layout) -> u8 {
    match layout {
        Layout::Geometry => 0,
        Layout::Position => 1,
        Layout::Measured => 2,
    }
}

/// Whether the number with these bits is an accuracy: finite, and not below zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> is_distance(bits)))]
pub(super) fn is_accuracy(bits: u64) -> bool {
    bits < 0x7ff0_0000_0000_0000 || bits == 0x8000_0000_0000_0000
}

/// The room for a tag and both parts. A sum that is too large to hold stays too large.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if 1 + accuracy + payload > usize::MAX { usize::MAX as int } else { 1 + accuracy + payload }),
))]
fn encoded_bytes(accuracy: usize, payload: usize) -> usize {
    if accuracy >= usize::MAX - payload { usize::MAX } else { 1 + accuracy + payload }
}

/// The tag, the bytes of the accuracy, which only a measured point has, and the payload.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ =~= encoded(layout, accuracy@, payload@)))]
pub(super) fn framed(layout: Layout, accuracy: &[u8], payload: &[u8]) -> Vec<u8> {
    let mut out: Vec<u8> = Vec::with_capacity(encoded_bytes(accuracy.len(), payload.len()));
    out.push(tag(layout));
    out.extend_from_slice(accuracy);
    out.extend_from_slice(payload);
    out
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn an_accuracy_is_finite_and_not_below_zero() {
    let numbers = [
        0.0, -0.0, f64::MIN_POSITIVE, 5e-324, -5e-324, 12.5, -12.5, f64::MAX, f64::MIN, f64::INFINITY, f64::NEG_INFINITY,
        f64::NAN, -f64::NAN,
    ];
    for number in numbers {
        assert_eq!(is_accuracy(number.to_bits()), number.is_finite() && number >= 0.0, "{number}");
    }
    assert_eq!(encoded_bytes(8, 5), 14);
    assert_eq!(encoded_bytes(1, usize::MAX - 1), usize::MAX);
}
