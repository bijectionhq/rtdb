use std::collections::BTreeSet;

use rtdb_types::store::read::{KeyRange, MAX_PAGE_ENTRIES};
use rtdb_types::applied_cut::RestoreMark;
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, position::WireBasis as Basis};

const MAX_RANGES: usize = 256;
const MAX_GROUPS: usize = 128;
const MAX_EFFECTS: usize = 16_384;
const PAGE_KEY_BYTES: usize = 512 * 1024;

pub struct StoreChanges {
    ranges: Vec<KeyRange>,
    pub after: Basis,
    through: Basis,
    after_key: Option<Vec<u8>>,
    limit: usize,
}

pub struct StoreChangedKeys {
    pub keys: Vec<Vec<u8>>,
    pub version: Option<Basis>,
    pub covered_through: Basis,
    pub more_in_version: bool,
    /// The restore the page's cursor crosses, reported ahead of any key: every version after its cap up to its record
    /// reads as never written.
    pub restored: Option<RestoreMark>,
}

impl StoreChanges {
    pub fn new(mut ranges: Vec<KeyRange>, after: Basis, through: Basis, after_key: Option<Vec<u8>>, limit: usize) -> Result<Self> {
        if ranges.is_empty() || ranges.len() > MAX_RANGES || !(1..=MAX_PAGE_ENTRIES).contains(&limit)
            || after.database_id() != through.database_id() || after > through
            || after_key.as_ref().is_some_and(|key| after == through || !ranges.iter().any(|range| range.contains(key)))
        {
            return Err(Anomaly::incorrect("rtdb.store/change-range", "Invalid Store change interval, ranges or page limit"));
        }
        for range in &ranges { range.check()?; }
        ranges.sort_unstable_by(|left, right| left.start.cmp(&right.start));
        let mut disjoint: Vec<KeyRange> = Vec::new();
        for range in ranges {
            if let Some(previous) = disjoint.last_mut()
                && previous.end.as_ref().is_none_or(|end| end.as_slice() > range.start.as_slice())
            {
                if previous.end.as_ref().is_some_and(|end| range.end.as_ref().is_none_or(|next| next > end)) {
                    previous.end = range.end;
                }
            } else {
                disjoint.push(range);
            }
        }
        Ok(Self { ranges: disjoint, after, through, after_key, limit })
    }

    fn contains(&self, key: &[u8]) -> bool {
        let past = self.ranges.partition_point(|range| range.start.as_slice() <= key);
        past > 0 && self.ranges[past - 1].contains(key)
    }

    pub fn ranges(&self) -> &[KeyRange] { &self.ranges }

    pub fn through(&self) -> Basis { self.through }

    /// This request without its continuation: a split group whose version a restore undid is never resumed, and the
    /// page starts again past the restore's record.
    pub fn restarted(&self) -> Self {
        Self { ranges: self.ranges.clone(), after: self.after, through: self.through, after_key: None, limit: self.limit }
    }

    pub fn continues(&self) -> bool { self.after_key.is_some() }

    /// One page of `groups`, which a feed bound reads no further than `upper`, at or below `through`.
    pub fn page<'a, K: Iterator<Item = &'a [u8]>>(
        &self, floor: Basis, head: Basis, upper: Basis, groups: impl IntoIterator<Item = (Basis, usize, K)>,
    ) -> Result<StoreChangedKeys> {
        if self.after.database_id() != head.database_id() || self.after < floor {
            return Err(Anomaly::new(AnomalyCategory::NotFound, "rtdb/cursor-expired", "The Store change cursor is below the retained floor"));
        }
        if self.through > head {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/change-basis-ahead", "The requested basis has not applied"));
        }
        let mut covered = self.after;
        let mut effects_seen = 0usize;
        for (index, (version, effects, keys)) in groups.into_iter().enumerate() {
            if version > self.through { break; }
            if index == MAX_GROUPS || index > 0 && effects_seen.saturating_add(effects) > MAX_EFFECTS {
                return Ok(StoreChangedKeys::covered(covered));
            }
            if let Some(after_key) = &self.after_key {
                if self.after.position().checked_add(1) != Some(version.position()) { return Err(invalid_continuation()); }
                return self.group(version, keys, Some(after_key));
            }
            let page = self.group(version, keys, None)?;
            if !page.keys.is_empty() { return Ok(page); }
            covered = version;
            effects_seen = effects_seen.saturating_add(effects);
        }
        if self.after_key.is_some() { return Err(invalid_continuation()); }
        Ok(StoreChangedKeys::covered(upper.min(self.through)))
    }

    fn group<'a>(&self, version: Basis, keys: impl Iterator<Item = &'a [u8]>, after_key: Option<&[u8]>) -> Result<StoreChangedKeys> {
        let mut selected = BTreeSet::new();
        let mut continuation_found = after_key.is_none();
        let mut more = false;
        for key in keys.filter(|key| self.contains(key)) {
            if let Some(after_key) = after_key {
                continuation_found |= key == after_key;
                if key <= after_key { continue; }
            }
            selected.insert(key);
            if selected.len() > self.limit {
                selected.pop_last();
                more = true;
            }
        }
        if !continuation_found { return Err(invalid_continuation()); }
        let mut bytes = 0usize;
        let mut keys = Vec::new();
        for key in selected {
            bytes = bytes.saturating_add(key.len()).saturating_add(5);
            if bytes > PAGE_KEY_BYTES && !keys.is_empty() {
                more = true;
                break;
            }
            keys.push(key.to_vec());
        }
        if keys.is_empty() { return Ok(StoreChangedKeys::covered(version)); }
        let covered_through = if more {
            Basis::new(version.database_id(), version.position() - 1)
        } else {
            version
        };
        Ok(StoreChangedKeys { keys, version: Some(version), covered_through, more_in_version: more, restored: None })
    }
}

impl StoreChangedKeys {
    fn covered(covered_through: Basis) -> Self {
        Self { keys: Vec::new(), version: None, covered_through, more_in_version: false, restored: None }
    }
}

fn invalid_continuation() -> Anomaly {
    Anomaly::incorrect("rtdb.store/change-continuation", "The changed-keys continuation does not name a key in the adjacent Store version")
}

#[cfg(test)]
#[test]
fn a_split_store_change_page_covers_the_prior_version_until_resumed() {
    let database = [7; 16];
    let after = Basis::new(database, 3);
    let version = Basis::new(database, 4);
    let ranges = vec![KeyRange { start: b"a".to_vec(), end: Some(b"z".to_vec()) }];
    let page = StoreChanges::new(ranges.clone(), after, version, None, 1).unwrap()
        .page(after, version, version, [(version, 2, [b"a".as_slice(), b"b".as_slice()].into_iter())]).unwrap();
    assert_eq!(page.keys, [b"a".to_vec()]);
    assert_eq!(page.covered_through, after);
    assert!(page.more_in_version);

    let resumed = StoreChanges::new(ranges, after, version, Some(page.keys[0].clone()), 1).unwrap()
        .page(after, version, version, [(version, 2, [b"a".as_slice(), b"b".as_slice()].into_iter())]).unwrap();
    assert_eq!(resumed.keys, [b"b".to_vec()]);
    assert_eq!(resumed.covered_through, version);
    assert!(!resumed.more_in_version);
}
