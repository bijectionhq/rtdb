use std::cmp::Ordering;

use serde::{Deserialize, Serialize};

use crate::error::{Anomaly, Result};

pub const MAX_KEY_RANGE_BYTES: usize = 64;

#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "KeyRangeFields", into = "KeyRangeFields")]
pub struct KeyRange {
    start: Vec<u8>,
    end: Option<Vec<u8>>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct KeyRangeFields {
    start: Vec<u8>,
    end: Option<Vec<u8>>,
}

impl KeyRange {
    pub fn new(start: Vec<u8>, end: Option<Vec<u8>>) -> Result<Self> {
        if start.len() > MAX_KEY_RANGE_BYTES
            || end.as_ref().is_some_and(|upper| upper.len() > MAX_KEY_RANGE_BYTES || *upper <= start)
        {
            return Err(Anomaly::incorrect(
                "rtdb/invalid-key-range",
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

    pub fn contains(&self, key: &[u8]) -> bool {
        key >= self.start.as_slice() && self.end.as_deref().is_none_or(|end| key < end)
    }

    pub fn covers(&self, other: &Self) -> bool {
        self.start <= other.start
            && match (&self.end, &other.end) {
                (None, _) => true,
                (Some(end), Some(other_end)) => end >= other_end,
                (Some(_), None) => false,
            }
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

impl PartialOrd for KeyRange {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl TryFrom<KeyRangeFields> for KeyRange {
    type Error = Anomaly;

    fn try_from(fields: KeyRangeFields) -> Result<Self> {
        Self::new(fields.start, fields.end)
    }
}

impl From<KeyRange> for KeyRangeFields {
    fn from(range: KeyRange) -> Self {
        Self { start: range.start, end: range.end }
    }
}

#[cfg(test)]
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
