//! A half-open range of keys whose end may be absent.
//!
//! A range that covers another holds each of its keys. The Verus area `capability_narrowing` proves it.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use serde::{Deserialize, Serialize};
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::cmp as orders};

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use rtdb_value::error::{Anomaly, Result};
use rtdb_scalar::key_bounds::KeyBounds;
#[cfg(verus_keep_ghost)]
use rtdb_scalar::lex;
use rtdb_value::lex_native;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_KEY_RANGE_BYTES: usize = 64;

#[allow(clippy::derived_hash_with_manual_eq, reason = "Both the order and the hash use the two endpoints.")]
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Debug, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Serialize, Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(try_from = "KeyRangeFields", into = "KeyRangeFields"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct KeyRange {
    start: Vec<u8>,
    end: Option<Vec<u8>>,
}

#[cfg(verus_keep_ghost)]
verus! {

impl KeyRange {
    pub closed spec fn low(self) -> Seq<u8> { self.start@ }

    pub closed spec fn high(self) -> Option<Seq<u8>> {
        match self.end {
            Some(end) => Some(end@),
            None => None,
        }
    }

    /// Ranges with the same start sort by end, with an absent end last.
    pub open spec fn precedes(self, other: Self) -> bool {
        lex::before(self.low(), other.low()) || self.low() == other.low() && match (self.high(), other.high()) {
            (Some(end), Some(right)) => lex::before(end, right),
            (Some(_), None) => true,
            (None, _) => false,
        }
    }

    pub open spec fn range_order(self, other: Self) -> Ordering {
        if self.precedes(other) { Ordering::Less }
        else if other.precedes(self) { Ordering::Greater }
        else { Ordering::Equal }
    }

    pub open spec fn holds(self, key: Seq<u8>) -> bool {
        !lex::before(key, self.low()) && match self.high() {
            Some(end) => lex::before(key, end),
            None => true,
        }
    }

    /// Its bounds lie at or outside those of `other`.
    pub open spec fn spans(self, other: Self) -> bool {
        !lex::before(other.low(), self.low()) && match (self.high(), other.high()) {
            (None, _) => true,
            (Some(end), Some(inner)) => !lex::before(end, inner),
            (Some(_), None) => false,
        }
    }
}

impl orders::PartialEqSpecImpl for KeyRange {
    open spec fn obeys_eq_spec() -> bool { true }
    open spec fn eq_spec(&self, other: &Self) -> bool {
        self.low() == other.low() && self.high() == other.high()
    }
}

impl orders::PartialOrdSpecImpl for KeyRange {
    open spec fn obeys_partial_cmp_spec() -> bool { true }
    open spec fn partial_cmp_spec(&self, other: &Self) -> Option<Ordering> { Some(self.range_order(*other)) }
}

impl orders::OrdSpecImpl for KeyRange {
    open spec fn obeys_cmp_spec() -> bool { true }
    open spec fn cmp_spec(&self, other: &Self) -> Ordering { self.range_order(*other) }
}

pub proof fn a_spanned_key_is_held(outer: KeyRange, inner: KeyRange, key: Seq<u8>)
    requires outer.spans(inner), inner.holds(key),
    ensures outer.holds(key),
{
    lex::chained(outer.low(), inner.low(), key);
    if let (Some(end), Some(within)) = (outer.high(), inner.high()) { lex::leads(key, within, end); }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl KeyRange {
    /// The range as the verified [`KeyBounds`] read it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.low@ == self.low(),
        match out.high {
            Some(end) => self.high() == Some(end@),
            None => self.high() == None,
        },
        forall|key: Seq<u8>| #[trigger] out.holds(key) == self.holds(key),
    ))]
    fn bounds(&self) -> KeyBounds<'_> {
        let high = match &self.end {
            Some(end) => Some(end.as_slice()),
            None => None,
        };
        KeyBounds { low: self.start.as_slice(), high }
    }

    /// Both limits include byte 64. A missing upper bound is distinct from an empty one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> start@.len() <= 64 && (match end {
            Some(stop) => stop@.len() <= 64 && lex::before(start@, stop@),
            None => true,
        }),
        out matches Some(range) ==> range.holds(start@) && range.low() == start@ && range.high() == match end {
            Some(stop) => Some(stop@),
            None => None,
        },
    ))]
    pub(crate) fn checked(start: Vec<u8>, end: Option<Vec<u8>>) -> Option<Self> {
        let range = Self { start, end };
        let bounds = range.bounds();
        if bounds.low.len() > MAX_KEY_RANGE_BYTES { return None; }
        if let Some(stop) = bounds.high {
            if stop.len() > MAX_KEY_RANGE_BYTES { return None; }
        }
        if bounds.is_proper() { Some(range) } else { None }
    }

    /// Copy the two borrowed endpoints without changing the set of keys.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.low() == shared.low@,
        match shared.high {
            Some(end) => out.high() == Some(end@),
            None => out.high() == None,
        },
        forall|key: Seq<u8>| #[trigger] out.holds(key) == shared.holds(key),
    ))]
    fn own_shared(shared: KeyBounds<'_>) -> Self {
        let mut start = Vec::with_capacity(shared.low.len());
        start.extend_from_slice(shared.low);
        let end = match shared.high {
            Some(high) => {
                let mut stop = Vec::with_capacity(high.len());
                stop.extend_from_slice(high);
                Some(stop)
            }
            None => None,
        };
        Self { start, end }
    }

    /// The range of the keys that both hold, or `None` where they share none ([`KeyBounds::shared`]).
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
        Some(range) => {
            &&& range.holds(range.low())
            &&& range.low() == self.low() || range.low() == other.low()
            &&& range.high() == self.high() || range.high() == other.high()
            &&& (range.high() == None) == (self.high() == None && other.high() == None)
            &&& forall|key: Seq<u8>| #[trigger] range.holds(key) == (self.holds(key) && other.holds(key))
        },
        None => forall|key: Seq<u8>| !(#[trigger] self.holds(key) && other.holds(key)),
    }))]
    pub fn intersect(&self, other: &Self) -> Option<Self> {
        let left = self.bounds();
        let right = other.bounds();
        match left.shared(right) {
            None => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|key: Seq<u8>| !(#[trigger] self.holds(key) && other.holds(key)) by {
                        assert(!(left.holds(key) && right.holds(key)));
                    }
                }
                None
            }
            Some(shared) => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    lex::order(shared.low@, shared.low@);
                    assert(shared.holds(shared.low@));
                    assert forall|key: Seq<u8>| #[trigger] shared.holds(key) == (self.holds(key) && other.holds(key)) by {
                        assert(shared.holds(key) == (left.holds(key) && right.holds(key)));
                    }
                }
                Some(Self::own_shared(shared))
            }
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == self.holds(key@),
        out == lex::selects_key(self.low(), self.high(), key@),
    ))]
    pub fn contains(&self, key: &[u8]) -> bool {
        #[cfg(verus_keep_ghost)]
        proof! {
            lex::before_is_precedes(key@, self.low());
            if let Some(end) = self.high() { lex::before_is_precedes(key@, end); }
        }
        !matches!(lex_native::compare(key, self.start.as_slice()), Ordering::Less) && match &self.end {
            Some(end) => matches!(lex_native::compare(key, end.as_slice()), Ordering::Less),
            None => true,
        }
    }

    /// Whether each key of `other` is one of `self`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == self.spans(*other),
            out ==> forall|key: Seq<u8>| #[trigger] other.holds(key) ==> self.holds(key),
    ))]
    pub fn covers(&self, other: &Self) -> bool {
        let covered = !matches!(lex_native::compare(other.start.as_slice(), self.start.as_slice()), Ordering::Less)
            && match (&self.end, &other.end) {
                (None, _) => true,
                (Some(end), Some(inner)) => !matches!(lex_native::compare(end.as_slice(), inner.as_slice()), Ordering::Less),
                (Some(_), None) => false,
            };
        #[cfg(verus_keep_ghost)]
        proof! {
            if covered {
                assert forall|key: Seq<u8>| #[trigger] other.holds(key) implies self.holds(key) by {
                    a_spanned_key_is_held(*self, *other, key);
                }
            }
        }
        covered
    }
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Serialize, Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(deny_unknown_fields))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
struct KeyRangeFields {
    start: Vec<u8>,
    end: Option<Vec<u8>>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl KeyRange {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.low()))]
    pub fn start(&self) -> &[u8] {
        self.start.as_slice()
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        match out {
            Some(stop) => self.high() == Some(stop@),
            None => self.high() is None,
        },
    ))]
    pub fn end(&self) -> Option<&[u8]> {
        match &self.end {
            Some(stop) => Some(stop.as_slice()),
            None => None,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Ord for KeyRange {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == self.range_order(*other),
        (out == Ordering::Equal) == (self.low() == other.low() && self.high() == other.high()),
    ))]
    fn cmp(&self, other: &Self) -> Ordering {
        self.bounds().order(other.bounds())
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PartialOrd for KeyRange {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == Some(self.range_order(*other))))]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Eq for KeyRange {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PartialEq for KeyRange {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self.low() == other.low() && self.high() == other.high()),
    ))]
    fn eq(&self, other: &Self) -> bool {
        matches!(self.cmp(other), Ordering::Equal)
    }
}

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::external)]
impl TryFrom<KeyRangeFields> for KeyRange {
    type Error = Anomaly;

    fn try_from(fields: KeyRangeFields) -> Result<Self> {
        Self::new(fields.start, fields.end)
    }
}

#[cfg(verus_keep_ghost)]
verus! {
impl KeyRange {
    pub closed spec fn start_spec(self) -> Vec<u8> { self.start }
    pub closed spec fn end_spec(self) -> Option<Vec<u8>> { self.end }
}

impl KeyRangeFields {
    pub closed spec fn start_spec(self) -> Vec<u8> { self.start }
    pub closed spec fn end_spec(self) -> Option<Vec<u8>> { self.end }
}

impl vstd::std_specs::convert::FromSpecImpl<KeyRange> for KeyRangeFields {
    open spec fn obeys_from_spec() -> bool { true }
    closed spec fn from_spec(source: KeyRange) -> Self {
        Self { start: source.start, end: source.end }
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl From<KeyRange> for KeyRangeFields {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.start_spec() == range.start_spec(),
        out.end_spec() == range.end_spec(),
    ))]
    fn from(range: KeyRange) -> Self {
        Self { start: range.start, end: range.end }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn wire_fields_preserve_the_start_and_optional_exclusive_end() {
        for end in [Some(vec![1, 0]), None] {
            let range = KeyRange::new(vec![1], end.clone()).unwrap();
            let wire = serde_json::to_value(&range).unwrap();
            assert_eq!(wire, serde_json::json!({"start": [1], "end": end}));
            assert_eq!(serde_json::from_value::<KeyRange>(wire).unwrap(), range);
        }
    }

    #[test]
    fn range_order_breaks_start_ties_by_end_with_unbounded_last() {
        let ranges = [
            KeyRange::bounded(vec![1], vec![1, 0]).unwrap(),
            KeyRange::bounded(vec![1], vec![2]).unwrap(),
            KeyRange::new(vec![1], None).unwrap(),
            KeyRange::new(vec![1, 0], None).unwrap(),
        ];
        for (i, left) in ranges.iter().enumerate() {
            for (j, right) in ranges.iter().enumerate() {
                let copy = right.clone();
                assert_eq!(left.cmp(&copy), i.cmp(&j));
                assert_eq!(left.partial_cmp(&copy), Some(i.cmp(&j)));
                assert_eq!(*left == copy, i == j);
            }
        }
    }

    #[test]
    fn both_bounds_accept_exactly_sixty_four_bytes_and_preserve_every_byte() {
        let start = vec![0; 64];
        let mut stop = start.clone();
        stop[63] = 1;
        let range = KeyRange::bounded(start.clone(), stop.clone()).unwrap();
        assert_eq!(range.start(), start.as_slice());
        assert_eq!(range.end(), Some(stop.as_slice()));
        assert!(range.contains(&start));
        assert!(!range.contains(&stop));
        stop.push(0);
        assert!(KeyRange::bounded(start.clone(), stop.clone()).is_err());
        assert!(serde_json::from_value::<KeyRange>(serde_json::json!({"start": start, "end": stop})).is_err());
        assert!(KeyRange::bounded(Vec::new(), Vec::new()).is_err());
        assert!(KeyRange::new(Vec::new(), None).unwrap().contains(&[]));
    }

    #[test]
    fn intersection_keeps_the_later_start_and_the_earlier_present_end() {
        let left = KeyRange::bounded(vec![1], vec![1, 0]).unwrap();
        let touching = KeyRange::new(vec![1, 0], None).unwrap();
        assert_eq!(left.intersect(&touching), None);
        assert_eq!(touching.intersect(&left), None);

        let all = KeyRange::new(vec![], None).unwrap();
        let right = KeyRange::bounded(vec![1], vec![2]).unwrap();
        let expected = KeyRange::bounded(vec![1, 0], vec![2]).unwrap();
        assert_eq!(right.intersect(&touching), Some(expected.clone()));
        assert_eq!(touching.intersect(&right), Some(expected));
        assert_eq!(all.intersect(&touching), Some(touching.clone()));
        assert_eq!(touching.intersect(&all), Some(touching));
    }

    #[test]
    fn key_range_validates_bounds_and_containment() {
        assert!(KeyRange::bounded(b"b".to_vec(), b"b".to_vec()).is_err());
        assert!(KeyRange::bounded(b"c".to_vec(), b"b".to_vec()).is_err());
        assert!(KeyRange::new(vec![0; MAX_KEY_RANGE_BYTES + 1], None).is_err());
        let wide = KeyRange::bounded(b"a".to_vec(), b"d".to_vec()).unwrap();
        let narrow = KeyRange::bounded(b"b".to_vec(), b"c".to_vec()).unwrap();
        let unbounded = KeyRange::new(b"a".to_vec(), None).unwrap();
        assert!(wide.covers(&narrow));
        assert!(!narrow.covers(&wide));
        assert!(unbounded.covers(&wide));
        assert!(!wide.covers(&unbounded));
        assert!(wide.contains(b"a"));
        assert!(!wide.contains(b"d"));
        assert_eq!(wide.intersect(&narrow), Some(narrow));
        assert!(serde_json::from_str::<KeyRange>(r#"{"start":[2],"end":[1]}"#).is_err());
    }
}
