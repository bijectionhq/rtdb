//! The front of a key range, as a page in key order reads it.
//!
//! A page wants the next few rows of its range, while a section may hold any number of entries that ended before the cut.
//! The front passes over an assertion whose retraction the same section holds at or below the cut: the two add nothing. It
//! keeps every other retraction, because its assertion lies in another section.

#[path = "front_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod front_step;

use std::borrow::Borrow;

use rtdb_storage_encoding::index_key::KeyRange;

use super::{HeadSection, ScanDirection, Section, Sign, SignedEntry, page_rows::{self, PageRows}, selection::Selection, weight};
use super::sliced_entry_key;

/// What a page asks of the front of a range.
#[derive(Clone, Copy, Debug)]
pub struct Reading {
    pub direction: ScanDirection,
    /// How many row keys to keep.
    pub keys: usize,
    /// Whether a version and a valid slice follow the row key in the key of an entry.
    pub sliced: bool,
}

/// What a page holds of one range.
#[derive(Clone, Debug)]
pub struct RangeFront<T> {
    pub held: T,
    /// The last row key that the front looked at, where the range goes on. The front holds what counts up to it, and what it
    /// holds after it is incomplete.
    pub stop: Option<Vec<u8>>,
}

/// The row key of an entry: what its key holds before a version and a valid slice.
fn row_key(entry: &SignedEntry, sliced: bool) -> &[u8] {
    let prefix = if sliced { sliced_entry_key(&entry.key) } else { None };
    front_step::row_key(&entry.key, prefix)
}

/// Gathers the front of one range of one section from entries in the order of the page.
pub struct Front<T> {
    cut: u64,
    reading: Reading,
    kept: Vec<T>,
    /// The row keys before the current one.
    left: PageRows,
    at: Option<Vec<u8>>,
    goes_on: bool,
}

impl<T: Borrow<SignedEntry>> Front<T> {
    pub fn new(cut: u64, reading: Reading) -> Self {
        Self { cut, reading, kept: Vec::new(), left: PageRows::new(reading.keys), at: None, goes_on: false }
    }

    /// Takes the next entries of the range, which are given in key order. Tells whether the page needs more of them.
    pub fn take(&mut self, entries: impl DoubleEndedIterator<Item = T>) -> bool {
        match self.reading.direction {
            ScanDirection::Forward => self.walk(entries),
            ScanDirection::Reverse => self.walk(entries.rev()),
        }
    }

    fn walk(&mut self, mut entries: impl Iterator<Item = T>) -> bool { entries.all(|entry| self.offer(entry)) }

    fn begin_row(&mut self, key: &[u8]) -> bool {
        let changed = front_step::starts_row(self.at.as_deref().map(|at| at == key));
        let next = if changed { self.left.leaves(self.kept.len()) } else { None };
        let Some(left) = front_step::advance(self.left, changed, next) else {
            self.goes_on = true;
            return false;
        };
        self.left = left;
        if changed {
            self.at = Some(front_step::remember(self.at.take(), key));
        }
        true
    }

    /// Stops only between two row keys, so no version of a row is left behind.
    fn offer(&mut self, entry: T) -> bool {
        let next: &SignedEntry = entry.borrow();
        if front_step::skip_entry(weight(Selection::All, self.cut, next)) { return true; }
        if !self.begin_row(row_key(next, self.reading.sliced)) { return false; }
        let ends = self.kept.last().map(|last| {
            let last: &SignedEntry = last.borrow();
            let same = front_step::same_edit(last.version == next.version, last.key == next.key);
            page_rows::cancels(same, last.sign == Sign::Plus, next.sign == Sign::Plus)
        });
        if front_step::remove_last(ends) { self.kept.pop(); } else { self.kept.push(entry); }
        true
    }

    /// The entries in key order, and where they stop.
    fn finish(self) -> (Vec<T>, Option<Vec<u8>>) {
        let Self { reading, mut kept, at, goes_on, .. } = self;
        if reading.direction == ScanDirection::Reverse { kept.reverse(); }
        (kept, front_step::stop_key(at, goes_on))
    }
}

impl Front<SignedEntry> {
    /// The memory that the kept entries hold.
    pub fn read_bytes(&self) -> u64 { super::entries_read_bytes(&self.kept, self.kept.capacity(), 0) }

    pub fn into_section(self) -> RangeFront<Section> {
        let (kept, stop) = self.finish();
        RangeFront { held: Section::sorted(kept), stop }
    }
}

impl Front<&SignedEntry> {
    fn copied(self) -> RangeFront<Section> {
        let (kept, stop) = self.finish();
        RangeFront { held: Section::sorted(kept.into_iter().cloned().collect()), stop }
    }
}

impl Section {
    /// The front of `range` at `cut`, as a section of its own.
    pub fn front(&self, range: &KeyRange, cut: u64, reading: Reading) -> RangeFront<Section> {
        let mut front = Front::new(cut, reading);
        front.take(self.candidates(range, cut, Selection::All));
        front.copied()
    }
}

impl HeadSection {
    /// The front of `range` at `cut`, as an immutable section.
    pub fn front(&self, range: &KeyRange, cut: u64, reading: Reading) -> RangeFront<Section> {
        let mut front = Front::new(cut, reading);
        front.take(self.entries_in(range));
        front.copied()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{version::VersionId, section::Summary};

    const WHOLE: KeyRange = (Vec::new(), Vec::new());

    fn entry(key: &str, version: u64, at: u64, sign: Sign) -> SignedEntry {
        SignedEntry {
            key: key.into(), version: VersionId { iid: [1; 16], system_from: version as i64, version, ordinal: 0 }, at, time: at as i64, sign,
            payload: Vec::new(), summary: Summary::default(),
        }
    }

    fn reading(direction: ScanDirection, keys: usize) -> Reading { Reading { direction, keys, sliced: false } }

    fn keys(section: &Section) -> Vec<(String, u64, Sign)> {
        section.entries().iter().map(|entry| (String::from_utf8(entry.key.clone()).unwrap(), entry.version.version, entry.sign)).collect()
    }

    /// Key `a` was written a thousand times, `b` was written once and ended, and `c` and `d` stand.
    fn rewritten() -> Section {
        let hot = (1..=1_000).flat_map(|at| {
            let ended = (at < 1_000).then(|| entry("a", at, at + 1, Sign::Minus));
            [Some(entry("a", at, at, Sign::Plus)), ended].into_iter().flatten()
        });
        Section::new(hot.chain([
            entry("b", 5, 5, Sign::Plus), entry("b", 5, 9, Sign::Minus), entry("c", 7, 7, Sign::Plus), entry("d", 8, 8, Sign::Plus),
        ]).collect())
    }

    #[test]
    fn a_front_holds_what_stands_and_passes_over_what_ended() {
        let section = rewritten();
        let front = section.front(&WHOLE, 1_000, reading(ScanDirection::Forward, 2));
        assert_eq!(keys(&front.held), [("a".into(), 1_000, Sign::Plus), ("c".into(), 7, Sign::Plus)]);
        assert_eq!(front.stop.as_deref(), Some(b"c".as_slice()));
        let back = section.front(&WHOLE, 1_000, reading(ScanDirection::Reverse, 1));
        assert_eq!((keys(&back.held), back.stop.as_deref()), (vec![("d".into(), 8, Sign::Plus)], Some(b"d".as_slice())));
        let all = section.front(&WHOLE, 1_000, reading(ScanDirection::Reverse, 3));
        assert_eq!((all.held.entries().len(), all.stop), (3, None), "the range ends with the front");
    }

    #[test]
    fn a_front_at_an_older_cut_holds_the_version_that_stood_there() {
        let front = rewritten().front(&WHOLE, 8, reading(ScanDirection::Forward, 9));
        assert_eq!(keys(&front.held), [
            ("a".into(), 8, Sign::Plus), ("b".into(), 5, Sign::Plus), ("c".into(), 7, Sign::Plus), ("d".into(), 8, Sign::Plus),
        ]);
    }

    #[test]
    fn a_retraction_without_its_assertion_stays() {
        let section = Section::new(vec![entry("a", 1, 2, Sign::Minus), entry("a", 2, 2, Sign::Plus), entry("a", 2, 3, Sign::Minus)]);
        for direction in [ScanDirection::Forward, ScanDirection::Reverse] {
            assert_eq!(keys(&section.front(&WHOLE, 3, reading(direction, 1)).held), [("a".into(), 1, Sign::Minus)]);
        }
    }

    #[test]
    fn a_live_segment_has_the_front_of_its_section() {
        let section = rewritten();
        let head = HeadSection::default().applied(section.entries());
        for direction in [ScanDirection::Forward, ScanDirection::Reverse] {
            for kept in 1..5 {
                let (live, stored) = (head.front(&WHOLE, 600, reading(direction, kept)), section.front(&WHOLE, 600, reading(direction, kept)));
                assert_eq!((live.held, live.stop), (stored.held, stored.stop));
            }
        }
    }

    #[test]
    fn a_head_seeks_both_ends_before_taking_a_page() {
        let mut entries = vec![entry("", 0, 0, Sign::Plus)];
        for i in 0..200 {
            let key = format!("{i:03}");
            let mut first = entry(&key, 0, 0, Sign::Minus);
            first.version = VersionId { iid: [0; 16], system_from: i64::MIN, version: 0, ordinal: 0 };
            entries.extend([first, entry(&key, 1, 1, Sign::Plus), entry(&key, 1, 3, Sign::Minus)]);
        }
        let section = Section::new(entries);
        let head = HeadSection::default().applied(section.entries());
        let bounds = ["", "000", "000\0", "056", "056a", "100", "199", "200", "z"];
        for lo in bounds {
            for hi in bounds {
                let range = (lo.as_bytes().to_vec(), hi.as_bytes().to_vec());
                let expected = section.entries().iter().filter(|e| rtdb_storage_encoding::index_key::KeySpan::of(&range).holds(&e.key));
                assert!(head.entries_in(&range).eq(expected.clone()));
                assert!(head.entries_in(&range).rev().eq(expected.rev()));
                for direction in [ScanDirection::Forward, ScanDirection::Reverse] {
                    let request = reading(direction, 2);
                    let live = head.front(&range, 3, request);
                    let stored = section.front(&range, 3, request);
                    assert_eq!((live.held, live.stop), (stored.held, stored.stop), "{range:?} {direction:?}");
                }
            }
        }
    }
}
