//! A half-open range of keys whose end may be absent.
//!
//! A range that covers another holds each of its keys. The Verus area `capability_narrowing` proves it.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use serde::{Deserialize, Serialize};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use crate::error::{Anomaly, Result};
#[cfg(verus_keep_ghost)]
use crate::lex;
use crate::lex_native;

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
pub const MAX_KEY_RANGE_BYTES: usize = 64;

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize))]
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
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.holds(key@)))]
    pub fn contains(&self, key: &[u8]) -> bool {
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

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::external)]
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::external_derive)]
struct KeyRangeFields {
    start: Vec<u8>,
    end: Option<Vec<u8>>,
}

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::external)]
impl KeyRange {
    pub fn new(start: Vec<u8>, end: Option<Vec<u8>>) -> Result<Self> {
        if start.len() > MAX_KEY_RANGE_BYTES
            || end.as_ref().is_some_and(|upper| upper.len() > MAX_KEY_RANGE_BYTES || *upper <= start)
        {
            return Err(Anomaly::from_code(crate::errors::INVALID_KEY_RANGE,
                "A key range requires bounds of at most 64 bytes with start < end",
            ));
        }
        Ok(Self { start, end })
    }

    pub fn bounded(start: Vec<u8>, end: Vec<u8>) -> Result<Self> {
        Self::new(start, Some(end))
    }

    pub fn start(&self) -> &[u8] {
        &self.start
    }

    pub fn end(&self) -> Option<&[u8]> {
        self.end.as_deref()
    }

    pub fn intersects(&self, other: &Self) -> bool {
        self.end.as_ref().is_none_or(|end| other.start < *end)
            && other.end.as_ref().is_none_or(|end| self.start < *end)
    }

    pub fn intersect(&self, other: &Self) -> Option<Self> {
        let start = std::cmp::max(&self.start, &other.start).clone();
        let end = match (&self.end, &other.end) {
            (Some(left), Some(right)) => Some(std::cmp::min(left, right).clone()),
            (Some(bound), None) | (None, Some(bound)) => Some(bound.clone()),
            (None, None) => None,
        };
        end.as_ref().is_none_or(|end| start < *end).then_some(Self { start, end })
    }
}

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::external)]
impl Ord for KeyRange {
    fn cmp(&self, other: &Self) -> Ordering {
        self.start.cmp(&other.start).then_with(|| match (&self.end, &other.end) {
            (Some(left), Some(right)) => left.cmp(right),
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (None, None) => Ordering::Equal,
        })
    }
}

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::external)]
impl PartialOrd for KeyRange {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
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

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::external)]
impl From<KeyRange> for KeyRangeFields {
    fn from(range: KeyRange) -> Self {
        Self { start: range.start, end: range.end }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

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
