//! The steps in which a page reads its ranges.
//!
//! A step opens the front of each range and answers up to the nearest place where one of them stopped. The next step goes on
//! from there. So a page holds a small part of its index at a time. Where a front stops depends on how the entries lie in the
//! files, and the page passes over it: it answers the same candidates as over the whole ranges.

use rtdb_index::section::{ScanDirection, front::Reading};
use rtdb_storage_encoding::index_key::KeyRange;
use rtdb_value::error::Result;

use super::{disordered, observed::OrderedRun, offered_suffix, step_parts::{grown, initial_keys, nearest, paired, parts, share}};

/// The ranges that a page still has to read.
pub struct Steps<'a> {
    reverse: bool,
    sliced: bool,
    keys: usize,
    rest: Vec<OrderedRun<'a>>,
}

impl<'a> Steps<'a> {
    /// `sliced` tells whether the entries of the index carry a version and a valid slice in their keys.
    pub fn new(runs: &[OrderedRun<'a>], reverse: bool, sliced: bool, rows: usize) -> Self {
        let rest = runs.iter().map(|run| OrderedRun { range: run.range.clone(), ..*run }).collect();
        Self { reverse, sliced, keys: initial_keys(rows), rest }
    }

    pub fn is_done(&self) -> bool { self.rest.is_empty() }

    /// The ranges to open for the next step.
    pub fn ranges(&self) -> Vec<KeyRange> { self.rest.iter().map(|run| run.range.clone()).collect() }

    pub fn reading(&self) -> Reading {
        Reading {
            direction: if self.reverse { ScanDirection::Reverse } else { ScanDirection::Forward },
            keys: share(self.keys, self.rest.len()),
            sliced: self.sliced,
        }
    }

    /// The parts that the opened fronts answer, each with the number of its front. `stops` says of each front where it stopped.
    pub fn answered(&mut self, stops: &[Option<&[u8]>]) -> Result<Vec<(usize, OrderedRun<'a>)>> {
        if !paired(stops.len(), self.rest.len()) { return Err(disordered()); }
        let positions = self.rest.iter().zip(stops)
            .map(|(run, &stop)| Ok(offered_suffix(stop, run.suffix_start)?.map(|suffix| (suffix, run.place))))
            .collect::<Result<Vec<_>>>()?;
        let last = nearest(&positions, self.reverse);
        let runs = std::mem::take(&mut self.rest);
        let Some(last) = last else { return Ok(runs.into_iter().enumerate().collect()) };
        let mut answered = Vec::with_capacity(runs.len());
        for (index, run) in runs.into_iter().enumerate() {
            let (looked_at, left) = parts(&run, self.reverse, last).ok_or_else(disordered)?;
            let part = |range| OrderedRun { range, suffix_start: run.suffix_start, place: run.place };
            answered.extend(looked_at.map(|range| (index, part(range))));
            self.rest.extend(left.map(part));
        }
        self.keys = grown(self.keys);
        Ok(answered)
    }
}

#[cfg(test)]
mod tests {
    use rtdb_index::{
        derive::ordered_keys, projection::VersionId, section::{EraseMask, IndexRead, Section, Sign, SignedEntry, Summary, ValidSlice, front::RangeFront},
    };
    use rtdb_storage_encoding::index_key::{ordered_bytes, successor};

    use super::*;
    use crate::sections::ordered_merge::{OrderedMerge, step_parts::{FIRST_KEYS, LAST_KEYS, RANGE_KEYS}};

    #[test]
    fn front_budgets_grow_from_the_clamped_page_and_never_starve_a_range() {
        assert_eq!(initial_keys(0), FIRST_KEYS);
        assert_eq!(initial_keys(129), 129);
        assert_eq!(initial_keys(usize::MAX), LAST_KEYS);
        assert_eq!(grown(129), 516);
        assert_eq!(grown(LAST_KEYS / 4), LAST_KEYS);
        assert_eq!(grown(usize::MAX), LAST_KEYS);
        assert_eq!(share(129, 2), 64);
        assert_eq!(share(129, 0), 129);
        assert_eq!(share(129, usize::MAX), RANGE_KEYS);
    }

    #[test]
    fn unmatched_fronts_leave_the_step_untouched() {
        let run = OrderedRun { range: (b"p".to_vec(), b"q".to_vec()), suffix_start: 1, place: b"p" };
        let mut steps = Steps::new(&[run], true, false, 129);
        assert!(steps.answered(&[]).is_err());
        assert!(steps.answered(&[None, None]).is_err());
        assert_eq!(steps.reading().keys, 129);
        assert_eq!(steps.answered(&[None]).unwrap().len(), 1);
        assert!(steps.is_done());
    }

    const PLACES: [&[u8]; 3] = [b"p", b"q", b"r"];
    const CUT: u64 = 60;

    fn next(state: &mut u64, below: u64) -> u64 {
        *state = state.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
        (*state >> 33) % below
    }

    /// A place is one byte, so every key at a place begins with it.
    fn key(place: &[u8], row: u64) -> Vec<u8> {
        let mut key = place.to_vec();
        ordered_bytes(&row.to_be_bytes(), &mut key);
        key
    }

    /// Three sections of rows that are written and ended at random, also after the cut.
    fn sections(state: &mut u64, sliced: bool) -> Vec<Section> {
        let mut entries = [Vec::new(), Vec::new(), Vec::new()];
        for place in PLACES {
            for row in 0..90 {
                let mut stands: Option<SignedEntry> = None;
                let mut at = 0;
                for _ in 0..next(state, 9) {
                    at += 1 + next(state, 12);
                    let file = ((at / 25) as usize).min(2);
                    if let Some(held) = stands.take() { entries[file].push(SignedEntry { at, time: at as i64, sign: Sign::Minus, ..held }); }
                    if next(state, 4) == 0 { continue; }
                    let version = VersionId { iid: [row as u8; 16], system_from: at as i64, version: at, ordinal: 0 };
                    let mut key = key(place, row);
                    if sliced {
                        version.encode(&mut key);
                        ValidSlice { from: 0, to: i64::MAX }.append(&mut key);
                    }
                    let put = SignedEntry {
                        key, version, at, time: at as i64, sign: Sign::Plus, payload: i64::MAX.to_be_bytes().to_vec(),
                        summary: Summary { rows: 1, length: 0, sums: Vec::new() },
                    };
                    entries[file].push(put.clone());
                    stands = Some(put);
                }
            }
        }
        entries.into_iter().map(Section::new).collect()
    }

    type Found = Vec<(Vec<u8>, Vec<u8>)>;

    fn candidates(read: &[(usize, OrderedRun<'_>)], sections: &[Vec<Section>], reverse: bool, sliced: bool) -> Found {
        let mask = EraseMask::default();
        let direction = if reverse { ScanDirection::Reverse } else { ScanDirection::Forward };
        let window = sliced.then_some((ValidSlice { from: 0, to: i64::MAX }, CUT as i64));
        let runs: Vec<_> = read.iter().map(|(index, run)| {
            let read = IndexRead::new(&sections[*index], CUT, &mask);
            (run, ordered_keys(&read, &run.range, direction, window).map(|key| (key, ())).collect::<Vec<_>>().into_iter())
        }).collect();
        let mut merge = OrderedMerge::new(reverse, runs).unwrap();
        let mut found = Vec::new();
        while let Some(candidate) = merge.next_candidate().unwrap() { found.push((candidate.suffix.to_vec(), candidate.place.to_vec())); }
        found
    }

    #[test]
    fn a_page_in_steps_answers_the_candidates_of_its_whole_ranges() {
        let mut state = 7;
        for round in 0..40 {
            let (reverse, sliced) = (round % 2 == 0, round % 4 < 2);
            let files = sections(&mut state, sliced);
            let runs: Vec<_> = PLACES.map(|place| OrderedRun { range: (key(place, next(&mut state, 20)), successor(place)), suffix_start: 1, place }).into();
            let whole = Steps::new(&runs, reverse, sliced, 1).answered(&[None, None, None]).unwrap();
            let expected = candidates(&whole, &vec![files.clone(); 3], reverse, sliced);

            let mut steps = Steps::new(&runs, reverse, sliced, 1);
            let mut found = Vec::new();
            let mut taken = 0;
            while !steps.is_done() {
                let keys = 1 + next(&mut state, 9) as usize;
                let fronts: Vec<Vec<RangeFront<Section>>> = steps.ranges().iter()
                    .map(|range| files.iter().map(|file| file.front(range, CUT, Reading { keys, ..steps.reading() })).collect()).collect();
                let nearest: Vec<Option<Vec<u8>>> = fronts.iter().map(|fronts| {
                    let stops = fronts.iter().filter_map(|front| front.stop.clone());
                    if reverse { stops.max() } else { stops.min() }
                }).collect();
                let stops: Vec<_> = nearest.iter().map(Option::as_deref).collect();
                let answered = steps.answered(&stops).unwrap();
                let held: Vec<Vec<Section>> = fronts.into_iter().map(|fronts| fronts.into_iter().map(|front| front.held).collect()).collect();
                found.extend(candidates(&answered, &held, reverse, sliced));
                taken += 1;
            }
            assert_eq!(found, expected, "round {round}");
            assert!(taken > 3, "the page took {taken} steps");
        }
    }

    #[test]
    fn a_step_answers_each_range_up_to_the_nearest_stop() {
        let runs = [b"p", b"q"].map(|place| OrderedRun { range: (place.to_vec(), successor(place)), suffix_start: 1, place });
        let mut steps = Steps::new(&runs, false, false, 10);
        assert_eq!(steps.reading().keys, FIRST_KEYS / 2);
        let answered = steps.answered(&[Some(b"pd".as_slice()), Some(b"qb".as_slice())]).unwrap();
        assert_eq!(answered.into_iter().map(|(index, run)| (index, run.range)).collect::<Vec<_>>(), [
            (0, (b"p".to_vec(), b"pc".to_vec())), (1, (b"q".to_vec(), b"qc".to_vec())),
        ]);
        assert_eq!(steps.ranges(), [(b"pc".to_vec(), b"q".to_vec()), (b"qc".to_vec(), b"r".to_vec())]);
        assert_eq!(steps.answered(&[None, None]).unwrap().len(), 2);
        assert!(steps.is_done());
    }
}
