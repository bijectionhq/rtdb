//! Which keys a range `[lo, hi)` holds. An empty `hi` leaves it unbounded, as in [`KeyRange`](super::KeyRange).
//!
//! No key is below the empty one, so without that rule a range to the last key would hold nothing. A range whose bounds are
//! equal holds nothing, and neither does one whose end lies below its start.
//! Verus area `key_span`.

#![allow(unexpected_cfgs, clippy::len_zero)]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use crate::lex;
use crate::lex_native;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A borrowed key range `[lo, hi)`.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub struct KeySpan<'a> {
    lo: &'a [u8],
    hi: &'a [u8],
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn ends_above(hi: Seq<u8>, key: Seq<u8>) -> bool { hi.len() == 0 || lex::before(key, hi) }

impl KeySpan<'_> {
    pub closed spec fn low(self) -> Seq<u8> { self.lo@ }

    pub closed spec fn high(self) -> Seq<u8> { self.hi@ }

    pub open spec fn has(self, key: Seq<u8>) -> bool { !lex::before(key, self.low()) && ends_above(self.high(), key) }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'a> KeySpan<'a> {
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.low() == lo@, out.high() == hi@))]
    pub fn new(lo: &'a [u8], hi: &'a [u8]) -> Self { Self { lo, hi } }

    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.low() == range.0@, out.high() == range.1@))]
    pub fn of(range: &'a (Vec<u8>, Vec<u8>)) -> Self { Self { lo: range.0.as_slice(), hi: range.1.as_slice() } }

    /// Whether the range holds `key`.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.has(key@)))]
    pub fn holds(self, key: &[u8]) -> bool {
        !matches!(lex_native::compare(key, self.lo), Ordering::Less) && self.reaches(key)
    }

    /// Whether the range ends above `key`. An ascending walk that starts at the range's start takes keys while this holds.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == ends_above(self.high(), key@)))]
    pub fn reaches(self, key: &[u8]) -> bool {
        self.hi.len() == 0 || matches!(lex_native::compare(key, self.hi), Ordering::Less)
    }

    /// Whether any key can lie in the range.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.has(self.low())))]
    pub fn is_open(self) -> bool {
        #[cfg(verus_keep_ghost)]
        proof! { lex::order(self.low(), self.low()); }
        self.reaches(self.lo)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_range_holds_its_start_and_not_its_end_and_an_empty_end_is_unbounded() {
        let held = |lo: &[u8], hi: &[u8]| [&b""[..], b"a", b"b", b"b\0", b"c", &[0xff, 0xff]].into_iter()
            .filter(|key| KeySpan::new(lo, hi).holds(key)).collect::<Vec<_>>();
        assert_eq!(held(b"b", b"c"), [&b"b"[..], b"b\0"]);
        assert_eq!(held(b"b", b""), [&b"b"[..], b"b\0", b"c", &[0xff, 0xff]]);
        assert_eq!(held(b"", b"").len(), 6);
        assert!(held(b"b", b"b").is_empty() && held(b"c", b"b").is_empty());
        assert!(!KeySpan::new(b"b", b"b").is_open() && !KeySpan::new(b"c", b"b").is_open());
        assert!(KeySpan::new(b"b", b"b\0").is_open() && KeySpan::new(b"b", b"").is_open() && KeySpan::new(b"", b"").is_open());
        assert_eq!(KeySpan::of(&(b"a".to_vec(), Vec::new())), KeySpan::new(b"a", b""));
    }
}
