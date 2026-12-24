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
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct KeySpan<'a> {
    lo: &'a [u8],
    hi: &'a [u8],
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn ends_above(hi: Seq<u8>, key: Seq<u8>) -> bool { hi.len() == 0 || lex::before(key, hi) }

pub open spec fn lies_in(range: (Vec<u8>, Vec<u8>), key: Seq<u8>) -> bool {
    !lex::before(key, range.0@) && ends_above(range.1@, key)
}

/// A key below one of two starts is below the later one, and a key below the nearer of two ends is below both.
spec fn nested(left: (Vec<u8>, Vec<u8>), right: (Vec<u8>, Vec<u8>), key: Seq<u8>) -> bool {
    &&& lex::before(left.0@, right.0@) && lex::before(key, left.0@) ==> lex::before(key, right.0@)
    &&& !lex::before(left.0@, right.0@) && lex::before(key, right.0@) ==> lex::before(key, left.0@)
    &&& lex::before(left.1@, right.1@) && lex::before(key, left.1@) ==> lex::before(key, right.1@)
    &&& !lex::before(left.1@, right.1@) && lex::before(key, right.1@) ==> lex::before(key, left.1@)
}

proof fn ends_nest(left: (Vec<u8>, Vec<u8>), right: (Vec<u8>, Vec<u8>), key: Seq<u8>)
    ensures nested(left, right, key),
{
    lex::order(left.0@, right.0@);
    lex::order(left.1@, right.1@);
    if lex::before(left.0@, right.0@) && lex::before(key, left.0@) { lex::transitive(key, left.0@, right.0@); }
    if lex::before(right.0@, left.0@) && lex::before(key, right.0@) { lex::transitive(key, right.0@, left.0@); }
    if lex::before(left.1@, right.1@) && lex::before(key, left.1@) { lex::transitive(key, left.1@, right.1@); }
    if lex::before(right.1@, left.1@) && lex::before(key, right.1@) { lex::transitive(key, right.1@, left.1@); }
}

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

/// The keys that both ranges hold.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|key: Seq<u8>| #[trigger] lies_in(out, key) == (lies_in(left, key) && lies_in(right, key)),
))]
pub fn intersection(left: (Vec<u8>, Vec<u8>), right: (Vec<u8>, Vec<u8>)) -> (Vec<u8>, Vec<u8>) {
    let later = matches!(lex_native::compare(left.0.as_slice(), right.0.as_slice()), Ordering::Less);
    let nearer = right.1.len() == 0
        || (left.1.len() != 0 && matches!(lex_native::compare(left.1.as_slice(), right.1.as_slice()), Ordering::Less));
    let both = (if later { right.0 } else { left.0 }, if nearer { left.1 } else { right.1 });
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|key: Seq<u8>| #[trigger] lies_in(both, key) == (lies_in(left, key) && lies_in(right, key)) by {
            ends_nest(left, right, key);
        }
    }
    both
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

    #[test]
    fn an_intersection_holds_what_both_ranges_hold() {
        let ends = [&b""[..], b"a", b"b", b"b\0", b"c"];
        let ranges = ends.iter().flat_map(|lo| ends.iter().map(move |hi| (lo.to_vec(), hi.to_vec()))).collect::<Vec<_>>();
        for left in &ranges {
            for right in &ranges {
                let both = intersection(left.clone(), right.clone());
                for key in ends.into_iter().chain([&[0xff][..]]) {
                    assert_eq!(KeySpan::of(&both).holds(key), KeySpan::of(left).holds(key) && KeySpan::of(right).holds(key),
                        "{key:?} in {left:?} and {right:?}");
                }
            }
        }
    }
}
