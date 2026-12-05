use std::ops::Bound;

use {rtdb_value::{error::{Anomaly, Result}, position::WireBasis as Basis}, rtdb_log::applied_cut::Cut};

mod range;

pub use store_filter::ValueFilter;

pub const MAX_PAGE_ENTRIES: usize = 4096;

/// A half-open key range `[start, end)`. `None` leaves the end unbounded.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct KeyRange {
    pub start: Vec<u8>,
    pub end: Option<Vec<u8>>,
}

impl KeyRange {
    pub fn check(&self) -> Result<()> {
        let end_le_start = self.end.as_ref().is_some_and(|end| *end <= self.start);
        if !range::range_nonempty(end_le_start) {
            return Err(Anomaly::incorrect("rtdb.store/empty-range", "A key range must be nonempty"));
        }
        Ok(())
    }

    /// The part of this range a page resuming past `after` in the read's direction still reads, so that a page's
    /// prefetch starts at its cursor rather than at the range's start.
    pub fn page_range(&self, after: Option<&[u8]>, reverse: bool) -> KeyRange {
        match after.filter(|after| self.contains(after)) {
            Some(after) if reverse => KeyRange { start: self.start.clone(), end: Some(after.to_vec()) },
            Some(after) => KeyRange { start: [after, &[0]].concat(), end: self.end.clone() },
            None => self.clone(),
        }
    }

    pub fn contains(&self, key: &[u8]) -> bool {
        let ge_start = key >= self.start.as_slice();
        let lt_end = self.end.as_ref().is_none_or(|end| key < end.as_slice());
        range::key_in_range(ge_start, lt_end)
    }

    /// The keys of this range past `after` in the read's direction: above it
    /// ascending, below it descending.
    pub fn bounds(&self, after: Option<&[u8]>, reverse: bool) -> (Bound<Vec<u8>>, Bound<Vec<u8>>) {
        let after_in_range = after.is_some_and(|after| self.contains(after));
        let (lower, upper) = range::continuation_bounds(
            self.start.clone(), self.end.clone(), after.map(<[u8]>::to_vec), after_in_range, reverse,
        );
        let lower = match lower {
            range::LowerBound::Included(key) => Bound::Included(key),
            range::LowerBound::Excluded(key) => Bound::Excluded(key),
        };
        let upper = match upper {
            range::UpperBound::Excluded(key) => Bound::Excluded(key),
            range::UpperBound::Unbounded => Bound::Unbounded,
        };
        (lower, upper)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoreRead {
    pub range: KeyRange,
    /// Resume strictly past this key, in the read's direction.
    pub after: Option<Vec<u8>>,
    pub limit: usize,
    pub projection: Projection,
    /// Return only entries whose whole value passes this filter, evaluated
    /// before the projection; `limit` counts returned entries.
    /// Bijection defines the filter.
    pub filter: Option<store_filter::ValueFilter>,
    /// Descend by key; `limit` then counts from the range's end. A reverse
    /// page equals the ascending page of the same range reversed.
    pub reverse: bool,
}

/// What a read returns of each value. Each equals projecting the whole value.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Projection {
    #[default]
    Values,
    Keys,
    /// The bytes `[start, start + len)` of each value, clipped to its length.
    Slice { start: u32, len: u32 },
}

impl Projection {
    pub fn apply(self, value: &[u8]) -> Option<Vec<u8>> {
        match self {
            Self::Values => Some(value.to_vec()),
            Self::Keys => None,
            Self::Slice { start, len } => {
                let start = (start as usize).min(value.len());
                let end = start.saturating_add(len as usize).min(value.len());
                Some(value[start..end].to_vec())
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoreEntry {
    pub key: Vec<u8>,
    pub value: Option<Vec<u8>>,
    pub written: Basis,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StorePage {
    pub cut: Cut,
    pub entries: Vec<StoreEntry>,
    /// Present when the limit stopped the page: resume past this key (the
    /// last returned, so the smallest on a reverse read).
    pub resume: Option<Vec<u8>>,
}

#[cfg(test)]
#[test]
fn store_read_cursor_bounds_exclude_the_last_key_in_both_directions() {
    let range = KeyRange { start: b"a".to_vec(), end: Some(b"z".to_vec()) };
    assert_eq!(
        range.bounds(Some(b"m"), false),
        (Bound::Excluded(b"m".to_vec()), Bound::Excluded(b"z".to_vec())),
    );
    assert_eq!(
        range.bounds(Some(b"m"), true),
        (Bound::Included(b"a".to_vec()), Bound::Excluded(b"m".to_vec())),
    );
}
