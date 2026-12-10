//! Signed, version-exact index entries, the sections that hold them and the exact additive summaries over them
//! (round-27 E1).
//!
//! A commit that puts a version asserts its entries (`+`); a commit that supersedes or deletes it retracts them (`−`).
//! Each entry names its version and the commit that wrote it, so a read at any retained cut nets the entries written at
//! or before the cut: a version's entries are visible exactly while the version is.
//! Summaries are sums of signed contributions, so a row count, a sum, a text index's document count and total length,
//! and a term's document frequency are exact at any cut with no correction and no row read.

use std::{cmp::Ordering, collections::{BinaryHeap, BTreeSet}};

use rtdb_format::index_key::KeyRange;
use rtdb_value::error::{Anomaly, Result};

use super::projection::VersionId;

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

/// One signed entry: its key, the version it derives from, the commit position and system time that wrote it, its sign,
/// the payload the scan checks (filter fields and the kind's residual input), and its summary contribution.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SignedEntry {
    pub key: Vec<u8>,
    pub version: VersionId,
    pub at: u64,
    pub time: i64,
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

    fn order(&self) -> (&[u8], VersionId, u64, Sign) { (&self.key, self.version, self.at, self.sign) }
}

/// The valid-time slice over which a ranked entry asserts or retracts its version.
/// The slice is a key suffix, so compaction can cancel entries only over the same slice.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ValidSlice {
    pub from: i64,
    pub to: i64,
}

impl ValidSlice {
    pub fn append(self, key: &mut Vec<u8>) {
        key.extend_from_slice(&self.from.to_be_bytes());
        key.extend_from_slice(&self.to.to_be_bytes());
    }

    pub fn split(key: &[u8]) -> Option<(&[u8], Self)> {
        let (key, tail) = key.split_at_checked(key.len().checked_sub(16)?)?;
        let (from, to) = tail.split_at(8);
        Some((key, Self { from: i64::from_be_bytes(from.try_into().ok()?), to: i64::from_be_bytes(to.try_into().ok()?) }))
    }

    pub fn width(self) -> i128 { (i128::from(self.to) - i128::from(self.from)).max(0) }

    fn within(self, window: Self) -> i128 {
        Self { from: self.from.max(window.from), to: self.to.min(window.to) }.width()
    }
}

/// The versions a logical erase removed: every entry and every retraction naming one is hidden, at every cut, from the
/// erase on. A retraction is hidden too, because its key discloses the erased version's content.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EraseMask {
    erased: BTreeSet<VersionId>,
}

impl EraseMask {
    pub fn new(erased: impl IntoIterator<Item = VersionId>) -> Self { Self { erased: erased.into_iter().collect() } }

    pub fn hides(&self, version: &VersionId) -> bool { self.erased.contains(version) }

    /// Adds the versions a later erase removed.
    pub fn extend(&mut self, erased: impl IntoIterator<Item = VersionId>) { self.erased.extend(erased); }

    pub fn is_empty(&self) -> bool { self.erased.is_empty() }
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

    /// Adds the signed entries one commit wrote, merging them into key order.
    pub fn apply(&mut self, mut delta: Vec<SignedEntry>) {
        if delta.is_empty() { return; }
        delta.sort_by(|left, right| left.order().cmp(&right.order()));
        let held = std::mem::take(&mut self.entries);
        let mut merged = Vec::with_capacity(held.len() + delta.len());
        let (mut held, mut delta) = (held.into_iter().peekable(), delta.into_iter().peekable());
        loop {
            let next = match (held.peek(), delta.peek()) {
                (Some(left), Some(right)) if left.order() <= right.order() => held.next(),
                (Some(_), Some(_)) | (None, Some(_)) => delta.next(),
                (Some(_), None) => held.next(),
                (None, None) => break,
            };
            merged.extend(next);
        }
        self.entries = merged;
    }

    /// The entries whose keys lie in `range`, as a section of their own.
    pub fn within(&self, range: &KeyRange) -> Section { Section { entries: self.in_range(range).to_vec() } }

    /// This section without the entries `keep` refuses, as an erase rewrites a segment's section.
    pub fn retaining(&self, keep: impl Fn(&SignedEntry) -> bool) -> Section {
        Section { entries: self.entries.iter().filter(|entry| keep(entry)).cloned().collect() }
    }

    /// The stored form of this section, which [`Section::decode`] reads back: a format tag, then each entry in order.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = SECTION_FORMAT.to_vec();
        out.extend_from_slice(&(self.entries.len() as u64).to_be_bytes());
        for entry in &self.entries {
            out.extend_from_slice(&(entry.key.len() as u32).to_be_bytes());
            out.extend_from_slice(&entry.key);
            entry.version.encode(&mut out);
            out.extend_from_slice(&entry.at.to_be_bytes());
            out.extend_from_slice(&entry.time.to_be_bytes());
            out.push(match entry.sign { Sign::Minus => 0, Sign::Plus => 1 });
            out.extend_from_slice(&(entry.payload.len() as u32).to_be_bytes());
            out.extend_from_slice(&entry.payload);
            out.extend_from_slice(&entry.summary.rows.to_be_bytes());
            out.extend_from_slice(&entry.summary.length.to_be_bytes());
            out.extend_from_slice(&(entry.summary.sums.len() as u32).to_be_bytes());
            for sum in &entry.summary.sums { out.extend_from_slice(&sum.to_be_bytes()); }
        }
        out
    }

    /// Reads a stored section back, refusing `rtdb.index/corrupt-section` for bytes [`Section::encode`] did not write:
    /// another format tag, a truncated or trailing entry, or entries out of order.
    pub fn decode(bytes: &[u8]) -> Result<Section> {
        let mut rest = bytes.strip_prefix(SECTION_FORMAT.as_slice()).ok_or_else(|| corrupt("An index section has another format"))?;
        let count = u64::from_be_bytes(take::<8>(&mut rest)?);
        let mut entries = Vec::with_capacity(usize::try_from(count).unwrap_or(0).min(rest.len() / 64));
        for _ in 0..count {
            let key = take_bytes(&mut rest)?;
            let version = VersionId::decode(&take::<{ VersionId::ENCODED }>(&mut rest)?);
            let at = u64::from_be_bytes(take::<8>(&mut rest)?);
            let time = i64::from_be_bytes(take::<8>(&mut rest)?);
            let sign = match take::<1>(&mut rest)? {
                [0] => Sign::Minus,
                [1] => Sign::Plus,
                _ => return Err(corrupt("An index entry has no sign")),
            };
            let payload = take_bytes(&mut rest)?;
            let rows = i64::from_be_bytes(take::<8>(&mut rest)?);
            let length = i64::from_be_bytes(take::<8>(&mut rest)?);
            let width = u32::from_be_bytes(take::<4>(&mut rest)?);
            let sums = (0..width).map(|_| take::<16>(&mut rest).map(i128::from_be_bytes)).collect::<Result<Vec<_>>>()?;
            entries.push(SignedEntry { key, version, at, time, sign, payload, summary: Summary { rows, length, sums } });
        }
        if !rest.is_empty() { return Err(corrupt("An index section has bytes past its last entry")); }
        if entries.windows(2).any(|pair| pair[0].order() > pair[1].order()) {
            return Err(corrupt("An index section's entries are out of order"));
        }
        Ok(Section { entries })
    }

    /// The entries whose keys lie in `range`: entries are sorted by key, so they are one run.
    fn in_range(&self, range: &KeyRange) -> &[SignedEntry] {
        let start = self.entries.partition_point(|entry| entry.key.as_slice() < range.0.as_slice());
        let length = self.entries[start..].partition_point(|entry| within(range, &entry.key));
        &self.entries[start..start + length]
    }

    /// Merges sections in key order (compaction). An assertion and its retraction cancel only where both were written
    /// at or before `horizon`, the system time below which no reader takes a cut; above it both stay, so every retained
    /// cut reads as before. A version asserted or retracted twice is a fault.
    pub fn merge(sections: impl IntoIterator<Item = Section>, horizon: i64) -> Result<Section> {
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
            let settled = pluses == 1 && minuses == 1 && group.iter().all(|entry| entry.time <= horizon);
            if !settled { kept.extend_from_slice(group); }
            index = end;
        }
        Ok(Section { entries: kept })
    }
}

/// The tag every stored section starts with.
const SECTION_FORMAT: &[u8; 8] = b"rtdbix\x00\x01";

fn corrupt(message: &str) -> Anomaly { Anomaly::from_code(crate::errors::CORRUPT_SECTION, message) }

fn take<const N: usize>(rest: &mut &[u8]) -> Result<[u8; N]> {
    let (head, tail) = rest.split_at_checked(N).ok_or_else(|| corrupt("An index section ends inside an entry"))?;
    *rest = tail;
    Ok(head.try_into().unwrap_or([0; N]))
}

fn take_bytes(rest: &mut &[u8]) -> Result<Vec<u8>> {
    let length = usize::try_from(u32::from_be_bytes(take::<4>(rest)?)).map_err(|_| corrupt("An index field is too long"))?;
    let (head, tail) = rest.split_at_checked(length).ok_or_else(|| corrupt("An index section ends inside an entry"))?;
    *rest = tail;
    Ok(head.to_vec())
}

/// One read of an index at a cut: every section of every level and the head section, the cut, and the erase mask.
/// Coverage is exact: the sections hold every version visible at the cut, so there is no tail to scan and nothing to
/// decline.
pub struct IndexRead<'a> {
    pub sections: &'a [Section],
    pub cut: u64,
    pub mask: &'a EraseMask,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScanDirection {
    Forward,
    Reverse,
}

/// One run's unread entries, with the next entry ordered first in the read's direction.
struct Run<'a> {
    head: &'a SignedEntry,
    rest: std::slice::Iter<'a, SignedEntry>,
    direction: ScanDirection,
}

impl<'a> Run<'a> {
    fn new(mut rest: std::slice::Iter<'a, SignedEntry>, direction: ScanDirection) -> Option<Self> {
        let head = match direction {
            ScanDirection::Forward => rest.next(),
            ScanDirection::Reverse => rest.next_back(),
        }?;
        Some(Self { head, rest, direction })
    }

    fn advance(self) -> Option<Self> { Self::new(self.rest, self.direction) }
}

impl Ord for Run<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        // All runs in one heap have the same direction. BinaryHeap returns its largest entry first.
        match (self.direction, other.direction) {
            (ScanDirection::Forward, ScanDirection::Forward) => other.head.order().cmp(&self.head.order()),
            (ScanDirection::Reverse, ScanDirection::Reverse) => self.head.order().cmp(&other.head.order()),
            (ScanDirection::Forward, ScanDirection::Reverse) => Ordering::Less,
            (ScanDirection::Reverse, ScanDirection::Forward) => Ordering::Greater,
        }
    }
}

impl PartialOrd for Run<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}

impl PartialEq for Run<'_> {
    fn eq(&self, other: &Self) -> bool { self.cmp(other).is_eq() }
}

impl Eq for Run<'_> {}

impl<'a> IndexRead<'a> {
    fn counted(&self, entry: &SignedEntry) -> bool { entry.at <= self.cut && !self.mask.hides(&entry.version) }

    /// Pulls visible entries from the range in the requested direction, netting each key and version as it arrives.
    pub fn entries<'read>(
        &'read self, range: &KeyRange, direction: ScanDirection,
    ) -> impl Iterator<Item = &'a SignedEntry> + use<'a, 'read> {
        self.entries_by(range, direction, |key| key, |_| 1)
    }

    /// The ranked entries live at the cut and valid in `window`. The time slice follows the version in the key,
    /// so the merge nets all slices of that version in one group, including partial retractions.
    pub fn scan_valid<'read>(
        &'read self, range: &KeyRange, window: ValidSlice, now: i64,
    ) -> impl Iterator<Item = &'a SignedEntry> + use<'a, 'read> {
        self.entries_by(range, ScanDirection::Forward, valid_key, move |entry| valid_weight(entry, window, now))
    }

    fn entries_by<'read, W: Fn(&SignedEntry) -> i128 + 'read>(
        &'read self, range: &KeyRange, direction: ScanDirection, key_of: fn(&[u8]) -> &[u8], weight: W,
    ) -> impl Iterator<Item = &'a SignedEntry> + use<'a, 'read, W> {
        let mut runs = self.sections.iter().filter_map(|section| Run::new(section.in_range(range).iter(), direction))
            .collect::<BinaryHeap<_>>();
        let same_version = move |left: &SignedEntry, right: &SignedEntry| {
            left.version == right.version && key_of(&left.key) == key_of(&right.key)
        };
        std::iter::from_fn(move || {
            while let Some(run) = runs.pop() {
                let first = run.head;
                let mut next = Some(run);
                let mut net = 0i128;
                let mut assertion = None;
                while let Some(run) = next {
                    if self.counted(run.head) {
                        let amount = weight(run.head);
                        net += amount * i128::from(run.head.sign.factor());
                        if amount > 0 && run.head.sign == Sign::Plus {
                            assertion = Some(run.head);
                        }
                    }
                    if let Some(run) = run.advance() {
                        runs.push(run);
                    }
                    next = if runs.peek().is_some_and(|run| same_version(first, run.head)) { runs.pop() } else { None };
                }
                if net > 0 && let Some(entry) = assertion {
                    return Some(entry);
                }
            }
            None
        })
    }

    /// The visible entries in ascending key order.
    pub fn scan(&self, range: &KeyRange) -> Vec<&'a SignedEntry> {
        self.entries(range, ScanDirection::Forward).collect()
    }

    /// The exact summary of the entries in `range` visible at the cut: the sum of every counted entry's signed
    /// contribution, with no netting needed.
    pub fn summary(&self, range: &KeyRange, sums: usize) -> Summary {
        self.summarize(range, sums, |_| true)
    }

    /// Exact signed totals for ranked entries at the same system cut and valid instant as `scan_valid`.
    pub fn summary_valid(&self, range: &KeyRange, window: ValidSlice, now: i64) -> Summary {
        if window.width() == 1 {
            return self.summarize(range, 0, |entry| valid_weight(entry, window, now) > 0);
        }
        self.scan_valid(range, window, now).fold(Summary::default(), |total, entry| total.add(&entry.summary))
    }

    /// Totals whose retractions name the whole asserted slice.
    /// At any valid window a retraction removes exactly the contribution of the slice it names.
    pub fn summary_slices(&self, range: &KeyRange, window: ValidSlice, now: i64, sums: usize) -> Summary {
        self.summarize(range, sums, |entry| valid_weight(entry, window, now) > 0)
    }

    fn summarize(&self, range: &KeyRange, sums: usize, applies: impl Fn(&SignedEntry) -> bool) -> Summary {
        self.sections.iter()
            .flat_map(|section| section.in_range(range).iter())
            .filter(|entry| self.counted(entry) && applies(entry))
            .fold(Summary::zero(sums), |total, entry| total.add(&entry.signed_summary()))
    }
}

fn valid_key(key: &[u8]) -> &[u8] { ValidSlice::split(key).map_or(key, |(key, _)| key) }

fn valid_weight(entry: &SignedEntry, window: ValidSlice, now: i64) -> i128 {
    let Some(expiry) = entry.payload.last_chunk::<8>().copied().map(i64::from_be_bytes) else { return 0 };
    if now >= expiry { return 0; }
    ValidSlice::split(&entry.key).map_or(0, |(_, slice)| slice.within(window))
}

#[cfg(test)]
mod tests {
    use rtdb_format::index_key::prefix_range;

    use super::*;

    fn entry(key: &[u8], version: u8, at: u64, sign: Sign, rows_sum: i128) -> SignedEntry {
        SignedEntry {
            key: key.to_vec(), version: VersionId { iid: [version; 16], system_from: i64::from(version), ordinal: 0 }, at,
            time: i64::try_from(at).unwrap_or(i64::MAX) * 10, sign, payload: Vec::new(),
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
    fn a_section_merge_streams_visible_keys_in_either_direction() {
        let sections = [
            Section::new(vec![
                entry(b"a0", 1, 1, Sign::Plus, 0), entry(b"a1", 2, 1, Sign::Plus, 0),
                entry(b"a3", 3, 1, Sign::Plus, 0), entry(b"b", 4, 1, Sign::Plus, 0),
            ]),
            Section::new(vec![
                entry(b"a0", 1, 2, Sign::Minus, 0), entry(b"a2", 5, 2, Sign::Plus, 0),
                entry(b"a3", 7, 4, Sign::Plus, 0),
            ]),
            Section::new(vec![
                entry(b"a1", 2, 4, Sign::Minus, 0), entry(b"a3", 3, 4, Sign::Minus, 0),
            ]),
        ];
        let mask = EraseMask::new([VersionId { iid: [5; 16], system_from: 5, ordinal: 0 }]);
        let range = prefix_range(b"a".to_vec());
        let historical = read(&sections, 3, &mask);
        assert_eq!(historical.entries(&range, ScanDirection::Forward)
            .map(|hit| hit.key.as_slice()).collect::<Vec<_>>(), [b"a1", b"a3"]);
        assert_eq!(historical.entries(&range, ScanDirection::Reverse)
            .map(|hit| hit.key.as_slice()).collect::<Vec<_>>(), [b"a3", b"a1"]);
        let latest = read(&sections, 4, &mask);
        assert_eq!(latest.entries(&range, ScanDirection::Reverse).map(|hit| hit.version.iid).collect::<Vec<_>>(), [[7; 16]]);
    }

    #[test]
    fn an_erase_mask_hides_a_versions_entries_and_retractions_so_summaries_stay_exact() {
        let sections = [Section::new(vec![
            entry(b"a1", 1, 5, Sign::Plus, 10), entry(b"a1", 1, 9, Sign::Minus, 10), entry(b"a2", 2, 9, Sign::Plus, 3),
        ])];
        let mask = EraseMask::new([VersionId { iid: [2; 16], system_from: 2, ordinal: 0 }]);
        let all = prefix_range(b"a".to_vec());
        assert!(read(&sections, 9, &mask).scan(&all).is_empty());
        assert_eq!(read(&sections, 9, &mask).summary(&all, 1), Summary { rows: 0, length: 0, sums: vec![0] });
        let erased_first = EraseMask::new([VersionId { iid: [1; 16], system_from: 1, ordinal: 0 }]);
        assert_eq!(read(&sections, 6, &erased_first).summary(&all, 1), Summary::zero(1));
    }

    #[test]
    fn a_section_round_trips_its_stored_form_and_refuses_damaged_bytes() {
        let mut section = Section::new(vec![entry(b"b", 2, 9, Sign::Minus, -4), entry(b"a", 1, 5, Sign::Plus, 10)]);
        section.apply(vec![entry(b"a", 3, 11, Sign::Plus, 1)]);
        assert_eq!(section.entries().iter().map(|entry| entry.key.clone()).collect::<Vec<_>>(), [b"a".to_vec(), b"a".to_vec(), b"b".to_vec()]);
        let bytes = section.encode();
        assert_eq!(Section::decode(&bytes).unwrap(), section);
        assert!(Section::decode(&bytes[..bytes.len() - 1]).is_err());
        assert!(Section::decode(&[bytes.as_slice(), &[0]].concat()).is_err());
        assert!(Section::decode(b"another").is_err());
        assert_eq!(Section::decode(&Section::default().encode()).unwrap(), Section::default());
    }

    #[test]
    fn a_merge_cancels_a_pair_only_below_the_floor_and_refuses_a_twice_asserted_version() {
        let older = Section::new(vec![entry(b"a1", 1, 5, Sign::Plus, 0)]);
        let newer = Section::new(vec![entry(b"a1", 1, 9, Sign::Minus, 0)]);
        assert_eq!(Section::merge([older.clone(), newer.clone()], 80).unwrap().entries().len(), 2);
        assert!(Section::merge([older.clone(), newer], 90).unwrap().is_empty());
        assert!(Section::merge([older.clone(), older], 90).is_err());
    }
}
