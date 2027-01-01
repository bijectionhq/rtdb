//! Finds a key range in a stored section whose parts are read one by one.
//!
//! A reader keeps a [`SectionOutline`]: the size of the restart directory, the greatest key and the keys of some restarts.
//! [`SectionOutline::probes`] names the restarts whose keys narrow the search, and [`SectionOutline::part`] the bytes to read.
//! What a part holds is checked as [`Section::decode_ranges`] checks it. What lies outside of it is neither read nor checked.

use std::{collections::BTreeSet, ops::Range};

use rtdb_storage_encoding::index_key::KeyRange;
use rtdb_value::error::Result;

use super::{
    ENTRIES_START, Restarts, ScanDirection, SECTION_FORMAT, Section, SignedEntry, corrupt,
    key_run::{self, Fence, Place}, run_read::KeyOnly, take_entry,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod part_step;

/// The search for one end of a range stops where the two known restarts around it are at most this many bytes apart.
const NARROW: u64 = 128 << 10;

/// The stored size of a restart in the directory.
const RECORD: u64 = Restarts::RECORD as u64;

/// What a reader knows of a stored section before it reads entries.
#[derive(Clone, Debug)]
pub struct SectionOutline {
    entries: u64,
    restarts: u64,
    /// Where the entries end and the directory begins.
    end: u64,
    /// The greatest key.
    last: Vec<u8>,
    /// In order of their slots, and so of their keys. The first is the first restart, and it is always there.
    fences: Vec<Fence>,
}

/// A section whose two ends were read, and whose last restart is still to be read.
pub struct SectionEnds<'a> {
    entries: u64,
    restarts: u64,
    end: u64,
    record: &'a [u8],
    offset: u64,
}

impl<'a> SectionEnds<'a> {
    /// Reads the first and the last bytes of a section of `length` bytes. Either may be the whole section.
    /// A section without entries has nothing to find and is refused.
    pub fn read(length: u64, head: &[u8], tail: &'a [u8]) -> Result<Self> {
        let mut rest = head.strip_prefix(SECTION_FORMAT.as_slice()).ok_or_else(|| corrupt("An index section has another format"))?;
        let entries = u64::from_be_bytes(take_entry::<8>(&mut rest)?);
        let (body, restarts) = tail.split_last_chunk::<8>().ok_or_else(|| corrupt("An index section ends before its restart directory"))?;
        let restarts = u64::from_be_bytes(*restarts);
        let end = part_step::entries_end(length, restarts, RECORD, ENTRIES_START as u64)
            .ok_or_else(|| corrupt("An index section's restart directory exceeds the section"))?;
        let record = part_step::record_start(body.len(), Restarts::RECORD).and_then(|at| body.get(at..))
            .ok_or_else(|| corrupt("An index section ends before its restart directory"))?;
        let last = Restarts { table: record, end: position(end)? };
        last.in_order(entries)?;
        let (index, offset) = last.record(0).ok_or_else(|| corrupt("An index restart is missing"))?;
        if !part_step::opens_section(restarts, index, offset, ENTRIES_START) {
            return Err(corrupt("An index section's first restart is not its first entry"));
        }
        Ok(Self { entries, restarts, end, record, offset: offset as u64 })
    }

    /// Where the entries stand, which begin with the first restart.
    pub fn entries(&self) -> Range<u64> { ENTRIES_START as u64..self.end }

    /// The bytes from the last restart to the last entry.
    pub fn last(&self) -> Range<u64> { self.offset..self.end }

    /// The outline of a section whose first key is `first`, and whose bytes at [`Self::last`] are `last`.
    pub fn outline(&self, first: Vec<u8>, last: &[u8]) -> Result<SectionOutline> {
        let restarts = Restarts { table: self.record, end: position(self.end)? };
        let mut keys = Section::read_stored_run::<KeyOnly>(
            last, &restarts, self.entries, Some(&(Vec::new(), Vec::new())), &mut |_| Ok(()),
        )?.into_iter();
        let opening = keys.next().ok_or_else(|| corrupt("An index restart is missing"))?.key;
        let greatest = keys.next_back().map_or_else(|| opening.clone(), |entry| entry.key);
        let mut outline = SectionOutline {
            entries: self.entries, restarts: self.restarts, end: self.end, last: greatest,
            fences: vec![Fence { slot: 0, offset: ENTRIES_START as u64, key: first }],
        };
        outline.learn(self.restarts - 1, self.offset, opening)?;
        Ok(outline)
    }
}

/// A run of entries that starts at a restart and ends before one, or at the last entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SectionPart {
    restarts: Range<u64>,
    bytes: Range<u64>,
}

impl SectionPart {
    /// Where it stands in the stored section.
    pub fn bytes(&self) -> Range<u64> { self.bytes.clone() }
}

/// A checked part of the restart directory.
pub struct SectionDirectory<'a> {
    from: u64,
    restarts: Restarts<'a>,
}

impl SectionDirectory<'_> {
    /// Where the restart in `slot` stands in the stored section.
    pub fn offset(&self, slot: u64) -> Result<u64> { Ok(self.record(slot)?.1) }

    fn record(&self, slot: u64) -> Result<(u64, u64)> {
        part_step::place_in(slot, self.from).and_then(|at| self.restarts.record(at))
            .map(|(index, offset)| (index, offset as u64)).ok_or_else(|| corrupt("An index restart is missing"))
    }

    /// The first piece of `part` in `direction`, and the rest of it. A piece ends at the first restart that leaves it at least
    /// `bytes`. Without such a restart the piece is the whole part.
    pub fn split(&self, part: &SectionPart, bytes: u64, direction: ScanDirection) -> Result<(SectionPart, Option<SectionPart>)> {
        let SectionPart { restarts, bytes: span } = part;
        let reverse = direction == ScanDirection::Reverse;
        let cut = key_run::piece((restarts.start, restarts.end), (span.start, span.end), bytes, reverse, |slot| self.offset(slot))?;
        let Some((from, at)) = cut else { return Ok((part.clone(), None)); };
        let below = SectionPart { restarts: restarts.start..from, bytes: span.start..at };
        let above = SectionPart { restarts: from..restarts.end, bytes: at..span.end };
        Ok(match direction {
            ScanDirection::Forward => (below, Some(above)),
            ScanDirection::Reverse => (above, Some(below)),
        })
    }
}

/// The key of a restart, as far as the bytes from its start hold it.
#[derive(Debug, PartialEq, Eq)]
pub enum RestartKey<'a> {
    Whole(&'a [u8]),
    /// The key ends this many bytes after the start of the restart.
    EndsAt(u64),
}

/// The key of the restart that `bytes` starts with.
pub fn restart_key(bytes: &[u8]) -> Result<RestartKey<'_>> {
    let mut rest = bytes;
    let [header] = take_entry::<1>(&mut rest)?;
    if !part_step::starts_whole(header) { return Err(corrupt("An index restart does not start its entry")); }
    let length = u32::from_be_bytes(take_entry::<4>(&mut rest)?);
    Ok(match usize::try_from(length).ok().and_then(|length| rest.get(..length)) {
        Some(key) => RestartKey::Whole(key),
        None => RestartKey::EndsAt(part_step::key_end(length)),
    })
}

fn position(at: u64) -> Result<usize> { usize::try_from(at).map_err(|_| corrupt("An index section is too long")) }

impl SectionOutline {
    /// Whether an entry can lie in `range`.
    pub fn may_hold(&self, (lo, hi): &KeyRange) -> bool {
        key_run::may_hold(&self.fences, &self.last, lo, hi)
    }

    /// The memory that the outline holds.
    pub fn held_bytes(&self) -> usize {
        self.last.capacity() + self.fences.capacity() * size_of::<Fence>() + self.fences.iter().map(|fence| fence.key.capacity()).sum::<usize>()
    }

    /// Adds the key of a restart. A key that contradicts a known one is damage.
    pub fn learn(&mut self, slot: u64, offset: u64, key: Vec<u8>) -> Result<()> {
        match key_run::joins(&self.fences, slot, &key, &self.last) {
            Place::Known => {}
            Place::At(at) => self.fences.insert(at, Fence { slot, offset, key }),
            Place::Damage => return Err(corrupt("An index section's entries are out of order")),
        }
        Ok(())
    }

    /// The slot and the offset of the fence at `at`, or the end of the entries.
    fn stop(&self, at: usize) -> (u64, u64) { self.fences.get(at).map_or((self.restarts, self.end), |fence| (fence.slot, fence.offset)) }

    /// The last known restart below `range`, or the first of all, and the first known restart past `range`.
    /// Every entry in `range` lies between the two.
    fn around(&self, (lo, hi): &KeyRange) -> (usize, usize) { key_run::around(&self.fences, lo, hi) }

    /// The part that holds every entry of `range`, as far as the known restarts tell.
    pub fn part(&self, range: &KeyRange) -> SectionPart {
        let (from, to) = self.around(range);
        let ((slot, offset), (past, end)) = (self.stop(from), self.stop(to));
        SectionPart { restarts: slot..past, bytes: offset..end }
    }

    /// The restarts whose keys bring the parts of `ranges` closer to their ends: three for each end that is still loose.
    /// With none left, the parts are as close as they get.
    pub fn probes<'r>(&self, ranges: impl IntoIterator<Item = &'r KeyRange>) -> BTreeSet<u64> {
        let mut probes = BTreeSet::new();
        for range in ranges {
            let (from, to) = self.around(range);
            let below = self.fences.get(from).is_some_and(|fence| fence.key < range.0);
            let (lower, upper) = part_step::loose_ends(below, from, to);
            for at in lower.into_iter().chain([upper]) {
                let ((slot, offset), (next, end)) = (self.stop(at), self.stop(at + 1));
                probes.extend((1..4).flat_map(|q| part_step::wide_probe(slot, next, offset, end, NARROW, q)));
            }
        }
        probes
    }

    /// Where the directory names the restarts from the start of `first` to the end of `last`.
    pub fn directory_of(&self, first: &SectionPart, last: &SectionPart) -> Range<u64> {
        let past = part_step::directory_end(last.restarts.end, self.restarts);
        self.end + first.restarts.start * RECORD..self.end + past * RECORD
    }

    /// Reads and checks the bytes of the directory that [`Self::directory_of`] names for parts from `first` on.
    pub fn directory<'a>(&self, first: &SectionPart, bytes: &'a [u8]) -> Result<SectionDirectory<'a>> {
        let restarts = Restarts { table: bytes, end: position(self.end)? };
        restarts.in_order(self.entries)?;
        Ok(SectionDirectory { from: first.restarts.start, restarts })
    }

    /// Appends the entries of `range` in `bytes`, the stored bytes of `part`, to `entries`, whose keys all lie below it.
    pub fn decode_part(
        &self, directory: &SectionDirectory<'_>, part: &SectionPart, bytes: &[u8], range: &KeyRange, entries: &mut Vec<SignedEntry>,
        mut charge: impl FnMut(u64) -> Result<()>,
    ) -> Result<()> {
        let (count, end) = if part_step::is_last(part.restarts.end, self.restarts) { (self.entries, self.end) } else { directory.record(part.restarts.end)? };
        if !part_step::stands_at(part.bytes.start, part.bytes.end, directory.record(part.restarts.start)?.1, end) {
            return Err(corrupt("An index restart does not start its entry"));
        }
        let place = |slot: u64| part_step::place_in(slot, directory.from).and_then(|place| part_step::record_at(place, Restarts::RECORD));
        let table = place(part.restarts.start).zip(place(part.restarts.end)).and_then(|(from, to)| directory.restarts.table.get(from..to))
            .ok_or_else(|| corrupt("An index restart is missing"))?;
        Section::decode_run(bytes, &Restarts { table, end: position(end)? }, count, Some(range), entries, &mut charge)
    }
}

#[cfg(test)]
mod tests {
    use rtdb_storage_encoding::index_key::KeyRanges;

    use super::*;
    use crate::{version::VersionId, section::{Sign, Summary}};

    fn key(row: u32) -> Vec<u8> { format!("key/{row:06}").into_bytes() }

    fn section(rows: u32) -> Section {
        Section::new((0..rows).map(|row| {
            let mut iid = [0; 16];
            iid[..4].copy_from_slice(&row.to_be_bytes());
            SignedEntry {
                key: key(row / 3), version: VersionId { iid, system_from: 1, version: 1, ordinal: u64::from(row) }, at: 1, time: 1, sign: Sign::Plus,
                payload: vec![7; 40], summary: Summary::default(),
            }
        }).collect())
    }

    fn cut(bytes: &[u8], range: Range<u64>) -> &[u8] { &bytes[range.start as usize..range.end as usize] }

    fn outline(bytes: &[u8]) -> Result<SectionOutline> {
        let ends = SectionEnds::read(bytes.len() as u64, &bytes[..40], &bytes[bytes.len() - 40..])?;
        let RestartKey::Whole(first) = restart_key(cut(bytes, ends.entries()))? else { return Err(corrupt("The first key is cut")) };
        ends.outline(first.to_vec(), cut(bytes, ends.last()))
    }

    /// The entries of `range`, and the number of stored bytes that were decoded for them.
    fn read(bytes: &[u8], outline: &mut SectionOutline, range: &KeyRange) -> Result<(Section, u64)> {
        if !outline.may_hold(range) { return Ok((Section::default(), 0)); }
        let around = outline.part(range);
        let directory = outline.directory(&around, cut(bytes, outline.directory_of(&around, &around)))?;
        loop {
            let probes = outline.probes([range]);
            if probes.is_empty() { break; }
            for slot in probes {
                let offset = directory.offset(slot)?;
                let RestartKey::Whole(key) = restart_key(&bytes[offset as usize..])? else { return Err(corrupt("A key is cut")) };
                outline.learn(slot, offset, key.to_vec())?;
            }
        }
        let part = outline.part(range);
        let mut entries = Vec::new();
        outline.decode_part(&directory, &part, cut(bytes, part.bytes()), range, &mut entries, |_| Ok(()))?;
        Ok((Section::new(entries), part.bytes.end - part.bytes.start))
    }

    #[test]
    fn a_range_read_in_parts_is_the_range_of_the_whole_section() {
        let bytes = section(30_000).encode();
        let mut warm = outline(&bytes).unwrap();
        let ends = [Vec::new(), b"a".to_vec(), key(0), key(1), key(77), key(5_000), key(5_001), key(9_998), key(9_999), b"z".to_vec()];
        for lo in &ends {
            for hi in &ends {
                let ranges = KeyRanges::from(&(lo.clone(), hi.clone()));
                let Some(range) = ranges.only() else { continue };
                let expected = Section::decode_ranges(&bytes, &ranges, |_| Ok(())).unwrap();
                let (cold, _) = read(&bytes, &mut outline(&bytes).unwrap(), range).unwrap();
                assert_eq!(cold, expected, "{range:?}");
                assert_eq!(read(&bytes, &mut warm, range).unwrap().0, expected, "{range:?} from what earlier reads learned");
            }
        }
    }

    #[test]
    fn the_pieces_of_a_part_are_the_part_in_either_direction() {
        let bytes = section(30_000).encode();
        let outline = outline(&bytes).unwrap();
        let whole = (Vec::new(), Vec::new());
        let part = outline.part(&whole);
        let directory = outline.directory(&part, cut(&bytes, outline.directory_of(&part, &part))).unwrap();
        for direction in [ScanDirection::Forward, ScanDirection::Reverse] {
            for size in [1, 1 << 10, 100 << 10, u64::MAX] {
                let (mut left, mut entries, mut pieces) = (Some(part.clone()), Vec::new(), 0);
                while let Some(rest) = left {
                    let (piece, after) = directory.split(&rest, size, direction).unwrap();
                    assert!(after.is_none() || piece.bytes.end - piece.bytes.start >= size, "{direction:?} {size}");
                    outline.decode_part(&directory, &piece, cut(&bytes, piece.bytes()), &whole, &mut entries, |_| Ok(())).unwrap();
                    (left, pieces) = (after, pieces + 1);
                }
                assert_eq!(Section::new(entries), section(30_000), "{direction:?} {size}");
                assert_eq!(pieces == 1, size == u64::MAX);
            }
        }
    }

    #[test]
    fn a_narrow_range_costs_a_small_part_and_a_range_outside_costs_none() {
        let bytes = section(60_000).encode();
        let mut outline = outline(&bytes).unwrap();
        let (found, cost) = read(&bytes, &mut outline, &(key(10_000), key(10_001))).unwrap();
        assert_eq!(found.entries().len(), 3);
        assert!(cost <= 2 * NARROW && cost < bytes.len() as u64 / 8, "{cost} of {}", bytes.len());
        assert!(outline.probes([&(key(10_000), key(10_001))]).is_empty(), "a second search of one range asks for nothing");
        assert!(!outline.may_hold(&(b"z".to_vec(), Vec::new())));
        assert!(!outline.may_hold(&(b"a".to_vec(), b"b".to_vec())));
    }

    #[test]
    fn a_key_longer_than_what_was_read_says_where_it_ends() {
        let bytes = section(1).encode();
        let entry = &bytes[ENTRIES_START..];
        assert_eq!(restart_key(entry).unwrap(), RestartKey::Whole(&key(0)));
        let RestartKey::EndsAt(end) = restart_key(&entry[..8]).unwrap() else { panic!("the key is cut") };
        assert_eq!(restart_key(&entry[..end as usize]).unwrap(), RestartKey::Whole(&key(0)));
    }

    #[test]
    fn outline_checks_delta_slots_and_sums_without_expanding_their_values() {
        use rtdb_storage_encoding::index_key::ordered_component;

        for count in [1, 2, 32, 33, 35, 64] {
            let mut entries = section(count).into_entries();
            for entry in &mut entries {
                entry.key = [ordered_component(b"home\0"), entry.key.clone()].concat();
                entry.payload = vec![3; 64];
                entry.summary.sums = vec![i128::MIN, i128::MAX];
            }
            let section = Section::new(entries);
            let bytes = section.encode();
            let found = outline(&bytes).unwrap();
            assert_eq!(found.last, section.entries().last().unwrap().key);
            assert_eq!(found.fences.last().unwrap().key, section.entries()[((count - 1) / 32 * 32) as usize].key);
            assert_eq!(Section::decode(&bytes).unwrap(), section);

            let ends = SectionEnds::read(bytes.len() as u64, &bytes, &bytes).unwrap();
            let first = section.entries()[0].key.clone();
            let last = cut(&bytes, ends.last());
            let refuses = |data: &[u8]| assert_eq!(
                ends.outline(first.clone(), data).unwrap_err().code, crate::errors::CORRUPT_SECTION,
            );
            refuses(&last[..last.len() - 1]);
            refuses(&[last, &[0]].concat());
            if count == 2 {
                let mut damaged = last.to_vec();
                let summary = 2 * size_of::<i64>() + size_of::<u32>() + 2 * size_of::<i128>();
                let tag = last.len() - summary - 9;
                assert_eq!(damaged[tag], 8);
                damaged[tag] = 7;
                refuses(&damaged);

                let (total, restarts) = Section::directory(&bytes).unwrap();
                let mut charged = 0;
                let keys = Section::read_stored_run::<KeyOnly>(last, &restarts, total, None, &mut |extra| {
                    charged += extra;
                    Ok(())
                }).unwrap();
                assert_eq!(charged, first.len() as u64);
                assert_eq!(keys.len(), 2);
                assert!(keys.iter().all(|entry| entry.key == first));
                assert_eq!(size_of_val(&keys[0]), size_of::<Vec<u8>>());
            }
        }
    }

    #[test]
    fn damage_in_a_part_or_in_the_ends_is_refused() {
        let bytes = section(30_000).encode();
        let range = (key(5_000), key(5_001));
        let whole = outline(&bytes).unwrap();
        let mut found = whole.clone();
        read(&bytes, &mut found, &range).unwrap();
        let mut damaged = bytes.clone();
        damaged[found.part(&range).bytes().start as usize] ^= 2;
        assert_eq!(read(&damaged, &mut found, &range).unwrap_err().code, crate::errors::CORRUPT_SECTION);

        for at in [0, SECTION_FORMAT.len(), bytes.len() - 8, bytes.len() - 9] {
            let mut damaged = bytes.clone();
            damaged[at] ^= 0x80;
            assert_eq!(outline(&damaged).unwrap_err().code, crate::errors::CORRUPT_SECTION, "byte {at}");
        }
        assert!(whole.clone().learn(5, 100, b"z".to_vec()).is_err());
        assert!(whole.clone().learn(5, 100, b"a".to_vec()).is_err());
    }
}
