//! The sections of one index a read holds over the places it selects.
//!
//! Every index key leads with its ordered place, so a place's entries are one contiguous key run.
//! A window enclosing two sought ranges also encloses every place and every unsought prefix between them.
//! A reader that sees every row may hold such a window: what lies between costs it work but reveals nothing.
//! Any other reader holds only windows that the scope it reads under admits whole, so a section of an excluded place or
//! an unadmitted label prefix is never opened, charged or merged, and contributes nothing to the read's admission.

use rtdb_typed_model::read::{OwnerSectionSource, ReadSections};
use std::collections::BTreeSet;

use rtdb_index::{ranked_sections::RankedSectionsAtPlace, section::{IndexRead, SectionKey}};
use rtdb_storage_encoding::index_key::{KeyRange, KeyRanges, split_ordered_component};
use rtdb_value::error::{Anomaly, Result};

use super::{held_windows::{contains, windows_of, Asked}, RankedPageSource};
pub(crate) use super::held_windows::Reach;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod held_step;

/// Disjoint windows covering `ranges` within `reach`, in key order.
pub(crate) fn windows(ranges: &[KeyRange], reach: Reach) -> Vec<KeyRange> {
    let mut sorted: Vec<&KeyRange> = ranges.iter().collect();
    sorted.sort_unstable();
    let places: Vec<Option<Vec<u8>>> = sorted.iter().map(|(lo, _)| match reach {
        Reach::Places => split_ordered_component(lo).map(|(place, _)| place),
        Reach::Enclosing | Reach::Ranges => None,
    }).collect();
    let asked: Vec<Asked<'_>> = sorted.into_iter().zip(&places).map(|(range, place)| (range, place.as_deref())).collect();
    windows_of(&asked, reach)
}

/// Sections held over disjoint windows of one index.
pub(crate) struct Held<T> {
    windows: Vec<(KeyRange, T)>,
}

impl<T: ReadSections> Held<T> {
    /// Opens one window per [`windows`] of `ranges`.
    pub(crate) async fn open<S: RankedPageSource<Sections = T>>(
        captured: &S, key: &SectionKey, ranges: &[KeyRange], reach: Reach, budget: &mut S::Budget,
    ) -> Result<Self> {
        let mut held = Vec::new();
        for window in windows(ranges, reach) {
            let sections = captured.sections(key, &KeyRanges::from(&window), &[], budget).await?;
            held.push((window, sections));
        }
        Ok(Self { windows: held })
    }

    pub(crate) fn reads(&self) -> Reads<'_> {
        Reads { windows: self.windows.iter().map(|(window, held)| (window, held.read())).collect() }
    }
}

impl<T> Held<T> {
    /// Require one answer for every independently selected window.
    pub(crate) async fn open_owners<S: OwnerSectionSource<Sections = T>>(
        captured: &S, key: &SectionKey, ranges: &[KeyRange], reach: Reach, budget: &mut S::Budget,
    ) -> Result<Self> {
        let mut held = Vec::new();
        for window in windows(ranges, reach) {
            let owned = captured.owner_sections(key, &window, budget).await?;
            held.push((window, owned));
        }
        Ok(Self { windows: held })
    }

    /// The windows are disjoint, so their reads add.
    pub(crate) fn sections(&self) -> impl Iterator<Item = &T> {
        self.windows.iter().map(|(_, owned)| owned)
    }
}

static WHOLE: KeyRange = (Vec::new(), Vec::new());

/// The reads of held windows, each answering only for the ranges its window contains.
pub(crate) struct Reads<'s> {
    windows: Vec<(&'s KeyRange, IndexRead<'s>)>,
}

impl<'s> Reads<'s> {
    /// One read holding every range.
    pub(crate) fn whole(read: IndexRead<'s>) -> Self {
        Self { windows: vec![(&WHOLE, read)] }
    }

    /// The read whose window contains `range`.
    pub(crate) fn at(&self, range: &KeyRange) -> Result<&IndexRead<'s>> {
        let starts = |index: usize| self.windows.get(index).is_some_and(|(window, _)| window.0 <= range.0);
        held_step::last_start(self.windows.len(), starts).and_then(|index| self.windows.get(index))
            .filter(|(window, _)| contains(window, range))
            .map(|(_, read)| read)
            .ok_or_else(|| Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "A sought range lies outside its held sections"))
    }
}

/// Sections that hold the ranges a read sought, opened together. No reader holds an entry between two of them.
pub(crate) struct Sought<T> {
    ranges: KeyRanges,
    held: T,
}

impl<T: ReadSections> Sought<T> {
    /// `held` are the sections of `ranges`. Refuses an entry that names no valid time, which a scan would pass over.
    pub(crate) fn new(ranges: KeyRanges, held: T) -> Result<Self> {
        let read = held.read();
        if !ranges.iter().all(|range| read.is_sliced(range)) {
            return Err(Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "A ranked entry names no valid time"));
        }
        Ok(Self { ranges, held })
    }

    pub(crate) fn reads(&self) -> Reads<'_> {
        Reads { windows: self.ranges.iter().map(|range| (range, self.held.read())).collect() }
    }

    /// Every place the operation selected, also one without an entry.
    pub(crate) fn at<'s>(&'s self, places: &'s BTreeSet<Vec<u8>>) -> Vec<RankedSectionsAtPlace<'s>> {
        places.iter().map(|place| RankedSectionsAtPlace { place, sections: self.held.read() }).collect()
    }
}

#[cfg(test)]
mod tests {
    use rtdb_storage_encoding::index_key::{KeySpan, ordered_component};

    use super::*;

    #[test]
    fn empty_sections_still_contribute_every_selected_place_in_order() {
        struct Empty(rtdb_index::section::EraseMask);
        impl ReadSections for Empty {
            fn read(&self) -> IndexRead<'_> { IndexRead::new(&[], 0, &self.0) }
        }
        let places = BTreeSet::from([b"b".to_vec(), b"a".to_vec(), b"c".to_vec()]);
        let held = Sought::new(KeyRanges::default(), Empty(Default::default())).unwrap();
        let views: Vec<_> = held.at(&places).into_iter().map(|view| view.place).collect();
        assert_eq!(views, [b"a".as_slice(), b"b".as_slice(), b"c".as_slice()]);
    }

    #[test]
    fn sought_sections_refuse_an_entry_without_a_valid_time_only_where_they_hold_it() {
        use rtdb_index::{projection::VersionId, section::{EraseMask, Section, Sign, SignedEntry, Summary, ValidSlice}};
        struct One([Section; 1], EraseMask);
        impl ReadSections for One {
            fn read(&self) -> IndexRead<'_> { IndexRead::new(&self.0, 1, &self.1) }
        }
        let version = VersionId { iid: [1; 16], system_from: 1, version: 1, ordinal: 0 };
        let entry = |name: &[u8], payload: Vec<u8>| {
            let mut key = name.to_vec();
            version.encode(&mut key);
            ValidSlice { from: 0, to: i64::MAX }.append(&mut key);
            SignedEntry { key, version, at: 1, time: 1, sign: Sign::Plus, payload, summary: Summary { rows: 1, length: 1, sums: Vec::new() } }
        };
        let section = Section::new(vec![entry(b"a", i64::MAX.to_be_bytes().to_vec()), entry(b"b", vec![0; 7])]);
        let open = |lo: &[u8], hi: &[u8]| {
            Sought::new(KeyRanges::from(&(lo.to_vec(), hi.to_vec())), One([section.clone()], EraseMask::default()))
        };
        assert!(open(b"a", b"b").is_ok());
        assert_eq!(open(b"a", b"c").err().unwrap().code, rtdb_index::errors::CORRUPT_SECTION);
        assert_eq!(open(b"b", b"").err().unwrap().code, rtdb_index::errors::CORRUPT_SECTION);
    }

    /// Text, exact vector and spatial searches read their sections only through ranges that they sought.
    #[test]
    fn sought_sections_scan_as_the_whole_index_does_and_hold_only_what_was_sought() {
        use rtdb_index::{projection::VersionId, section::{EraseMask, Section, Sign, SignedEntry, Summary, ValidSlice}};
        struct Held([Section; 2], EraseMask);
        impl ReadSections for Held {
            fn read(&self) -> IndexRead<'_> { IndexRead::new(&self.0, 8, &self.1) }
        }
        let mut seed = 0x9e37_79b9_7f4a_7c15_u64;
        let mut draw = |below: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % below
        };
        for _ in 0..200 {
            let mut runs = [Vec::new(), Vec::new()];
            for ordinal in 0..40_u64 {
                let version = VersionId { iid: [draw(200) as u8; 16], system_from: 1, version: 1, ordinal };
                let mut key = [ordered_component(&[b'a' + draw(4) as u8]).as_slice(), &[draw(5) as u8, draw(3) as u8]].concat();
                version.encode(&mut key);
                ValidSlice { from: draw(3) as i64, to: i64::MAX }.append(&mut key);
                let entry = |sign, at| SignedEntry {
                    key: key.clone(), version, at, time: 1, sign, payload: i64::MAX.to_be_bytes().to_vec(),
                    summary: Summary { rows: 1, length: 1, sums: Vec::new() },
                };
                runs[0].push(entry(Sign::Plus, 1));
                if draw(4) == 0 { runs[1].push(entry(Sign::Minus, 2)); }
            }
            let whole = runs.map(Section::new);
            let asked: Vec<_> = (0..1 + draw(5)).map(|_| at(&[b'a' + draw(4) as u8], &[draw(5) as u8])).collect();
            let ranges = KeyRanges::of(&asked);
            let selected = whole.each_ref().map(|section| section.selecting(&ranges));
            for (section, all) in selected.iter().zip(&whole) {
                assert_eq!(section.entries().len(), all.entries().iter()
                    .filter(|entry| asked.iter().any(|range| KeySpan::of(range).holds(&entry.key))).count());
            }
            let held = Sought::new(ranges, Held(selected, EraseMask::default())).unwrap();
            let (reads, mask) = (held.reads(), EraseMask::default());
            let all = IndexRead::new(&whole, 8, &mask);
            for range in &asked {
                for now in 0..3 {
                    let window = ValidSlice { from: now, to: now + 1 };
                    let found = reads.at(range).unwrap().scan_valid_slices(range, window, now).collect::<Vec<_>>();
                    assert_eq!(found, all.scan_valid_slices(range, window, now).collect::<Vec<_>>());
                }
            }
            assert!(reads.at(&(Vec::new(), Vec::new())).is_err());
        }
    }

    fn at(place: &[u8], suffix: &[u8]) -> KeyRange {
        let lo = [ordered_component(place).as_slice(), suffix].concat();
        let mut hi = lo.clone();
        hi.push(0xff);
        (lo, hi)
    }

    #[test]
    fn a_restricted_read_never_holds_a_window_between_its_places_or_ranges() {
        use super::super::held_windows::{place_reach, range_reach};

        let ranges = [at(b"c", b"1"), at(b"a", b"2"), at(b"a", b"1"), at(b"c", b"3")];
        assert_eq!(place_reach(true), range_reach(true));
        assert_eq!(windows(&ranges, place_reach(true)), vec![(at(b"a", b"1").0, at(b"c", b"3").1)]);
        assert_eq!(windows(&ranges, place_reach(false)), vec![
            (at(b"a", b"1").0, at(b"a", b"2").1),
            (at(b"c", b"1").0, at(b"c", b"3").1),
        ]);
        assert_eq!(windows(&ranges, range_reach(false)), vec![at(b"a", b"1"), at(b"a", b"2"), at(b"c", b"1"), at(b"c", b"3")]);
        let between = ordered_component(b"b");
        assert!(windows(&ranges, place_reach(false)).iter().all(|window| !contains(window, &(between.clone(), between.clone()))));
    }

    #[test]
    fn overlapping_and_unbounded_ranges_merge_into_one_window() {
        let open = (ordered_component(b"a"), Vec::new());
        assert_eq!(windows(&[at(b"a", b"1"), open.clone()], Reach::Ranges), vec![open.clone()]);
        assert_eq!(windows(&[open.clone(), at(b"b", b"1")], Reach::Places), vec![open]);
    }

    #[test]
    fn a_read_answers_only_for_ranges_its_window_contains() {
        let mask = rtdb_index::section::EraseMask::default();
        let read = IndexRead::new(&[], 0, &mask);
        let (first, second) = (at(b"a", b""), at(b"c", b""));
        let reads = Reads { windows: vec![(&first, read), (&second, read)] };
        assert!(reads.at(&at(b"a", b"1")).is_ok());
        assert!(reads.at(&at(b"c", b"1")).is_ok());
        assert!(reads.at(&at(b"b", b"1")).is_err());
        assert!(reads.at(&(first.0.clone(), second.1.clone())).is_err());
        assert!(Reads::whole(read).at(&(Vec::new(), Vec::new())).is_ok());
    }
}
