//! Database identity, root digests and register-safe names.

use crate::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub type Digest = [u8; 32];

/// Maximum number of byte ranges in a single filtered fork selection.
pub const MAX_FORK_FILTER_RANGES: usize = 64;

/// One half-open byte range `[start, end)` in unsigned lexicographic order (`end: None` is unbounded above).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ForkKeyRange {
    pub start: Vec<u8>,
    pub end: Option<Vec<u8>>,
}

impl ForkKeyRange {
    pub fn new(start: Vec<u8>, end: Option<Vec<u8>>) -> Result<Self> {
        let range = Self { start, end };
        range.check()?;
        Ok(range)
    }

    /// Half-open range covering every byte key starting with `prefix`.
    pub fn prefix(prefix: &[u8]) -> Self {
        let end = prefix.iter().rposition(|&byte| byte < u8::MAX).map(|index| {
            let mut upper = prefix[..=index].to_vec();
            upper[index] += 1;
            upper
        });
        Self { start: prefix.to_vec(), end }
    }

    pub fn check(&self) -> Result<()> {
        if self.end.as_ref().is_some_and(|end| end <= &self.start) {
            return Err(Anomaly::incorrect("rtdb/fork-range", "A fork range's end must lie above its start"));
        }
        Ok(())
    }

    pub fn contains(&self, key: &[u8]) -> bool {
        self.start.as_slice() <= key && self.end.as_deref().is_none_or(|end| key < end)
    }
}

/// Byte keys selected from the parent when preparing a filtered fork: a non-empty, sorted,
/// non-overlapping, non-adjacent set of at most `MAX_FORK_FILTER_RANGES` half-open byte ranges.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawForkFilter")]
pub struct ForkFilter {
    ranges: Vec<ForkKeyRange>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawForkFilter {
    ranges: Vec<ForkKeyRange>,
}

impl TryFrom<RawForkFilter> for ForkFilter {
    type Error = Anomaly;

    fn try_from(raw: RawForkFilter) -> Result<Self> {
        Self::new(raw.ranges)
    }
}

impl ForkFilter {
    pub fn new(ranges: Vec<ForkKeyRange>) -> Result<Self> {
        let filter = Self { ranges };
        filter.check()?;
        Ok(filter)
    }

    pub fn range(start: Vec<u8>, end: Option<Vec<u8>>) -> Result<Self> {
        Self::new(vec![ForkKeyRange::new(start, end)?])
    }

    pub fn prefix(prefix: &[u8]) -> Self {
        Self { ranges: vec![ForkKeyRange::prefix(prefix)] }
    }

    pub fn ranges(&self) -> &[ForkKeyRange] {
        &self.ranges
    }

    pub fn check(&self) -> Result<()> {
        if self.ranges.is_empty() {
            return Err(Anomaly::incorrect("rtdb/fork-range", "A fork filter requires at least one key range"));
        }
        if self.ranges.len() > MAX_FORK_FILTER_RANGES {
            return Err(Anomaly::incorrect(
                "rtdb/fork-range",
                format!("A fork filter admits at most {MAX_FORK_FILTER_RANGES} key ranges"),
            ));
        }
        for range in &self.ranges {
            range.check()?;
        }
        for pair in self.ranges.windows(2) {
            let Some(prev_end) = &pair[0].end else {
                return Err(Anomaly::incorrect("rtdb/fork-range", "An unbounded fork range must be last"));
            };
            if prev_end >= &pair[1].start {
                return Err(Anomaly::incorrect(
                    "rtdb/fork-range",
                    "Fork key ranges must be sorted, non-overlapping and non-adjacent",
                ));
            }
        }
        Ok(())
    }

    /// Canonical bytes of a fork selection for its digest and opening.
    pub fn split_bytes(&self) -> Result<Vec<u8>> {
        self.check()?;
        serde_json::to_vec(self).map_err(|error| Anomaly::fault("rtdb/split-filter", error.to_string()))
    }

    pub fn from_split_bytes(bytes: &[u8]) -> Result<Self> {
        let filter: Self = serde_json::from_slice(bytes)
            .map_err(|error| Anomaly::fault("rtdb/split-filter", error.to_string()))?;
        if filter.split_bytes()?.as_slice() != bytes {
            return Err(Anomaly::fault("rtdb/split-filter", "A split filter has a noncanonical encoding"));
        }
        Ok(filter)
    }

    pub fn contains(&self, key: &[u8]) -> bool {
        let index = self.ranges.partition_point(|range| range.start.as_slice() <= key);
        index > 0 && self.ranges[index - 1].end.as_deref().is_none_or(|end| key < end)
    }
}

/// One database: one history, never reused, so a stale reference can only end in `Gone`. Its id is the `DbId` of its
/// head register, and the log number storage's log names it by.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(transparent)]
pub struct LineageDbId(pub Uuid);

impl LineageDbId {
    pub fn from_log_number(log_number: u128) -> Self {
        Self(Uuid::from_u128(log_number))
    }

    pub fn log_number(self) -> u128 {
        self.0.as_u128()
    }

    /// The simple hex form: catalog names and `rank` keys.
    pub fn hex(self) -> String {
        self.0.simple().to_string()
    }
}

impl std::fmt::Display for LineageDbId {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.simple().fmt(formatter)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fork_filter_enforces_sorted_disjoint_non_adjacent_bounded_ranges() {
        assert_eq!(ForkFilter::new(Vec::new()).unwrap_err().code, "rtdb/fork-range");
        assert_eq!(ForkKeyRange::new(b"b".to_vec(), Some(b"b".to_vec())).unwrap_err().code, "rtdb/fork-range");
        assert_eq!(ForkKeyRange::new(b"c".to_vec(), Some(b"b".to_vec())).unwrap_err().code, "rtdb/fork-range");

        let max_ranges: Vec<_> = (0..MAX_FORK_FILTER_RANGES)
            .map(|i| ForkKeyRange { start: vec![(i * 2) as u8], end: Some(vec![(i * 2 + 1) as u8]) })
            .collect();
        let max_filter = ForkFilter::new(max_ranges.clone()).unwrap();
        assert_eq!(max_filter.ranges().len(), MAX_FORK_FILTER_RANGES);
        let mut too_many = max_ranges;
        too_many.push(ForkKeyRange { start: vec![(MAX_FORK_FILTER_RANGES * 2) as u8], end: None });
        assert_eq!(ForkFilter::new(too_many).unwrap_err().code, "rtdb/fork-range");

        for invalid in [
            vec![
                ForkKeyRange { start: b"c".to_vec(), end: Some(b"d".to_vec()) },
                ForkKeyRange { start: b"a".to_vec(), end: Some(b"b".to_vec()) },
            ],
            vec![
                ForkKeyRange { start: b"a".to_vec(), end: Some(b"c".to_vec()) },
                ForkKeyRange { start: b"b".to_vec(), end: Some(b"d".to_vec()) },
            ],
            vec![
                ForkKeyRange { start: b"a".to_vec(), end: Some(b"b".to_vec()) },
                ForkKeyRange { start: b"b".to_vec(), end: Some(b"c".to_vec()) },
            ],
            vec![
                ForkKeyRange { start: b"a".to_vec(), end: None },
                ForkKeyRange { start: b"z".to_vec(), end: None },
            ],
        ] {
            assert_eq!(ForkFilter::new(invalid).unwrap_err().code, "rtdb/fork-range");
        }

        let union = ForkFilter::new(vec![
            ForkKeyRange::new(b"a".to_vec(), Some(b"b".to_vec())).unwrap(),
            ForkKeyRange::new(b"b\x00".to_vec(), Some(b"c".to_vec())).unwrap(),
            ForkKeyRange::new(b"z".to_vec(), None).unwrap(),
        ]).unwrap();
        assert!(!union.contains(b""));
        assert!(union.contains(b"a"));
        assert!(union.contains(b"a\xff"));
        assert!(!union.contains(b"b"));
        assert!(union.contains(b"b\x00"));
        assert!(!union.contains(b"c"));
        assert!(!union.contains(b"y"));
        assert!(union.contains(b"z"));
        assert!(union.contains(b"z\xff"));
    }

    #[test]
    fn fork_filter_prefix_converts_to_exact_half_open_range() {
        assert_eq!(ForkKeyRange::prefix(b""), ForkKeyRange { start: Vec::new(), end: None });
        assert_eq!(ForkKeyRange::prefix(b"abc"), ForkKeyRange { start: b"abc".to_vec(), end: Some(b"abd".to_vec()) });
        assert_eq!(ForkKeyRange::prefix(&[b'a', 0xff]), ForkKeyRange { start: vec![b'a', 0xff], end: Some(vec![b'b']) });
        assert_eq!(ForkKeyRange::prefix(&[0xff, 0xff]), ForkKeyRange { start: vec![0xff, 0xff], end: None });
    }

    #[test]
    fn fork_filter_split_bytes_refuses_retired_and_noncanonical_encodings() {
        let filter = ForkFilter::new(vec![
            ForkKeyRange::prefix(b"left/"),
            ForkKeyRange::new(b"right/".to_vec(), None).unwrap(),
        ]).unwrap();
        let canonical = filter.split_bytes().unwrap();
        assert_eq!(ForkFilter::from_split_bytes(&canonical).unwrap(), filter);

        for invalid in [
            br#"{"Prefix":[97]}"#.as_slice(),
            br#"{"Range":{"start":[97],"end":null}}"#.as_slice(),
            br#"{"ranges":[]}"#.as_slice(),
            br#"{"ranges": [{"start":[97],"end":null}]}"#.as_slice(),
            br#"{"ranges":[{"start":[97],"end":[98]},{"start":[98],"end":[99]}]}"#.as_slice(),
            br#"{"ranges":[{"start":[97],"end":null}],"extra":1}"#.as_slice(),
        ] {
            assert_eq!(ForkFilter::from_split_bytes(invalid).unwrap_err().code, "rtdb/split-filter");
        }
    }
}
