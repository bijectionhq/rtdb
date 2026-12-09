//! Signed, version-exact index entries, the sections that hold them and the exact additive summaries over them
//! (round-27 E1).
//!
//! A commit that puts a version asserts its entries (`+`); a commit that supersedes or deletes it retracts them (`−`).
//! Each entry names its version and the commit that wrote it, so a read at any retained cut nets the entries written at
//! or before the cut: a version's entries are visible exactly while the version is.
//! Summaries are sums of signed contributions, so a row count, a sum, a text index's document count and total length,
//! and a term's document frequency are exact at any cut with no correction and no row read.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_format::index_key::KeyRange;
use rtdb_value::error::{Anomaly, Result};

use super::projection::VersionDigest;

/// Whether an entry asserts or retracts its version's entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Sign {
    Minus,
    Plus,
}

impl Sign {
    fn factor(self) -> i64 {
        match self {
            Self::Minus => -1,
            Self::Plus => 1,
        }
    }
}

/// The additive summary of a set of entries: rows, a length (a text document's token count, or a term's frequency)
/// and one sum per summed column. Integer only, so adding and subtracting are exact in any order.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Summary {
    pub rows: i64,
    pub length: i64,
    pub sums: Vec<i128>,
}

impl Summary {
    /// The summary of no entries, with `sums` summed columns.
    pub fn zero(sums: usize) -> Self { Self { rows: 0, length: 0, sums: vec![0; sums] } }

    pub fn add(&self, other: &Self) -> Self {
        let width = self.sums.len().max(other.sums.len());
        let at = |sums: &[i128], index: usize| sums.get(index).copied().unwrap_or(0);
        Self {
            rows: self.rows + other.rows,
            length: self.length + other.length,
            sums: (0..width).map(|index| at(&self.sums, index) + at(&other.sums, index)).collect(),
        }
    }

    pub fn negate(&self) -> Self {
        Self { rows: -self.rows, length: -self.length, sums: self.sums.iter().map(|sum| -sum).collect() }
    }
}

/// One signed entry: its key, the version it derives from, the commit position that wrote it, its sign, the payload
/// the scan checks (filter fields and the kind's residual input), and its summary contribution.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SignedEntry {
    pub key: Vec<u8>,
    pub version: VersionDigest,
    pub at: u64,
    pub sign: Sign,
    pub payload: Vec<u8>,
    pub summary: Summary,
}

impl SignedEntry {
    /// The entry's contribution to a summary: its summary, negated for a retraction.
    pub fn signed_summary(&self) -> Summary {
        match self.sign {
            Sign::Plus => self.summary.clone(),
            Sign::Minus => self.summary.negate(),
        }
    }

    fn order(&self) -> (&[u8], VersionDigest, u64, Sign) { (&self.key, self.version, self.at, self.sign) }
}

/// The versions a logical erase removed: every entry and every retraction naming one is hidden, at every cut, from the
/// erase on. A retraction is hidden too, because its key discloses the erased version's content.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EraseMask {
    erased: BTreeSet<VersionDigest>,
}

impl EraseMask {
    pub fn new(erased: impl IntoIterator<Item = VersionDigest>) -> Self { Self { erased: erased.into_iter().collect() } }

    pub fn hides(&self, version: &VersionDigest) -> bool { self.erased.contains(version) }
}

fn within((lo, hi): &KeyRange, key: &[u8]) -> bool { key >= lo.as_slice() && (hi.is_empty() || key < hi.as_slice()) }

/// A sorted run of signed entries: the in-memory head section the writer builds at apply, or one segment's section.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Section {
    entries: Vec<SignedEntry>,
}

impl Section {
    pub fn new(mut entries: Vec<SignedEntry>) -> Self {
        entries.sort_by(|left, right| left.order().cmp(&right.order()));
        Self { entries }
    }

    pub fn entries(&self) -> &[SignedEntry] { &self.entries }

    pub fn is_empty(&self) -> bool { self.entries.is_empty() }

    /// Adds the signed entries one commit wrote.
    pub fn apply(&mut self, delta: Vec<SignedEntry>) {
        self.entries.extend(delta);
        self.entries.sort_by(|left, right| left.order().cmp(&right.order()));
    }

    /// The entries whose keys lie in `range`: entries are sorted by key, so they are one run.
    fn in_range(&self, range: &KeyRange) -> &[SignedEntry] {
        let start = self.entries.partition_point(|entry| entry.key.as_slice() < range.0.as_slice());
        let length = self.entries[start..].partition_point(|entry| within(range, &entry.key));
        &self.entries[start..start + length]
    }

    /// Merges sections in key order (compaction). An assertion and its retraction cancel only where both were written
    /// at or before `floor`, the oldest cut any reader may still take; above it both stay, so every retained cut reads
    /// as before. A version asserted or retracted twice is a fault.
    pub fn merge(sections: impl IntoIterator<Item = Section>, floor: u64) -> Result<Section> {
        let mut all: Vec<SignedEntry> = sections.into_iter().flat_map(|section| section.entries).collect();
        all.sort_by(|left, right| left.order().cmp(&right.order()));
        let mut kept = Vec::with_capacity(all.len());
        let mut index = 0;
        while index < all.len() {
            let end = index + all[index..].iter().take_while(|entry| entry.key == all[index].key && entry.version == all[index].version).count();
            let group = &all[index..end];
            let pluses = group.iter().filter(|entry| entry.sign == Sign::Plus).count();
            let minuses = group.len() - pluses;
            if pluses > 1 || minuses > 1 {
                return Err(Anomaly::from_code(crate::errors::DUPLICATE_INDEX_ENTRY, "An index version was asserted or retracted twice"));
            }
            let settled = pluses == 1 && minuses == 1 && group.iter().all(|entry| entry.at <= floor);
            if !settled { kept.extend_from_slice(group); }
            index = end;
        }
        Ok(Section { entries: kept })
    }
}

/// One read of an index at a cut: every section of every level and the head section, the cut, and the erase mask.
/// Coverage is exact: the sections hold every version visible at the cut, so there is no tail to scan and nothing to
/// decline.
pub struct IndexRead<'a> {
    pub sections: &'a [Section],
    pub cut: u64,
    pub mask: &'a EraseMask,
}

impl<'a> IndexRead<'a> {
    fn counted(&self, entry: &SignedEntry) -> bool { entry.at <= self.cut && !self.mask.hides(&entry.version) }

    /// The entries in `range` whose versions are visible at the cut, in key order: those whose net sign over every
    /// section is an assertion.
    pub fn scan(&self, range: &KeyRange) -> Vec<&'a SignedEntry> {
        let mut net: BTreeMap<(&'a [u8], VersionDigest), (i64, Option<&'a SignedEntry>)> = BTreeMap::new();
        for section in self.sections {
            for entry in section.in_range(range).iter().filter(|entry| self.counted(entry)) {
                let slot = net.entry((entry.key.as_slice(), entry.version)).or_insert((0, None));
                slot.0 += entry.sign.factor();
                if entry.sign == Sign::Plus { slot.1 = Some(entry); }
            }
        }
        net.into_values().filter_map(|(sign, entry)| (sign > 0).then_some(entry).flatten()).collect()
    }

    /// The exact summary of the entries in `range` visible at the cut: the sum of every counted entry's signed
    /// contribution, with no netting needed.
    pub fn summary(&self, range: &KeyRange, sums: usize) -> Summary {
        self.sections.iter()
            .flat_map(|section| section.in_range(range).iter())
            .filter(|entry| self.counted(entry))
            .fold(Summary::zero(sums), |total, entry| total.add(&entry.signed_summary()))
    }
}

#[cfg(test)]
mod tests {
    use rtdb_format::index_key::prefix_range;

    use super::*;

    fn entry(key: &[u8], version: u8, at: u64, sign: Sign, rows_sum: i128) -> SignedEntry {
        SignedEntry {
            key: key.to_vec(), version: VersionDigest([version; 32]), at, sign, payload: Vec::new(),
            summary: Summary { rows: 1, length: 0, sums: vec![rows_sum] },
        }
    }

    fn read<'a>(sections: &'a [Section], cut: u64, mask: &'a EraseMask) -> IndexRead<'a> { IndexRead { sections, cut, mask } }

    #[test]
    fn a_superseded_version_is_visible_before_its_retraction_and_hidden_from_it() {
        let older = Section::new(vec![entry(b"a1", 1, 5, Sign::Plus, 10)]);
        let newer = Section::new(vec![entry(b"a1", 1, 9, Sign::Minus, 10), entry(b"a2", 2, 9, Sign::Plus, 3)]);
        let sections = [older, newer];
        let mask = EraseMask::default();
        let all = prefix_range(b"a".to_vec());
        assert_eq!(read(&sections, 6, &mask).scan(&all).len(), 1);
        assert_eq!(read(&sections, 9, &mask).scan(&all).iter().map(|entry| entry.key.clone()).collect::<Vec<_>>(), [b"a2".to_vec()]);
        assert_eq!(read(&sections, 6, &mask).summary(&all, 1), Summary { rows: 1, length: 0, sums: vec![10] });
        assert_eq!(read(&sections, 9, &mask).summary(&all, 1), Summary { rows: 1, length: 0, sums: vec![3] });
    }

    #[test]
    fn an_erase_mask_hides_a_versions_entries_and_retractions_so_summaries_stay_exact() {
        let sections = [Section::new(vec![
            entry(b"a1", 1, 5, Sign::Plus, 10), entry(b"a1", 1, 9, Sign::Minus, 10), entry(b"a2", 2, 9, Sign::Plus, 3),
        ])];
        let mask = EraseMask::new([VersionDigest([2; 32])]);
        let all = prefix_range(b"a".to_vec());
        assert!(read(&sections, 9, &mask).scan(&all).is_empty());
        assert_eq!(read(&sections, 9, &mask).summary(&all, 1), Summary { rows: 0, length: 0, sums: vec![0] });
        let erased_first = EraseMask::new([VersionDigest([1; 32])]);
        assert_eq!(read(&sections, 6, &erased_first).summary(&all, 1), Summary::zero(1));
    }

    #[test]
    fn a_merge_cancels_a_pair_only_below_the_floor_and_refuses_a_twice_asserted_version() {
        let older = Section::new(vec![entry(b"a1", 1, 5, Sign::Plus, 0)]);
        let newer = Section::new(vec![entry(b"a1", 1, 9, Sign::Minus, 0)]);
        assert_eq!(Section::merge([older.clone(), newer.clone()], 8).unwrap().entries().len(), 2);
        assert!(Section::merge([older.clone(), newer], 9).unwrap().is_empty());
        assert!(Section::merge([older.clone(), older], 9).is_err());
    }
}
