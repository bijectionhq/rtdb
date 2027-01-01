//! Which versions a point read, at one valid and one system time, still needs of each row.
//!
//! The resolver takes the versions of a row newest first and stops at one of them: the first that holds the valid time at
//! the cut, or an erase. No older version changes the answer. So a read that holds every version down to that one answers as
//! one that holds the whole history, and it can leave a file or a page unread whose versions are all older.
//!
//! The order in which files and pages are read settles nothing. A row that no version read so far stops stays open to
//! every file and page that may hold it.

use std::{cmp::Reverse, collections::{BTreeMap, BTreeSet}};

use rtdb_fold_core::temporal::{basis::Basis, repr::PointCell as AsOfResolver};
use rtdb_fold_persisted::{persisted::{file_reaches, page_reaches}, snapshot::Snapshot};
use rtdb_format::trie::TemporalSummary;
use rtdb_storage_encoding::{coord::Version, id::Iid, time::EventHeader};
use rtdb_value::{error::Result, time::TemporalBounds, timestamp::Timestamp};

use crate::{page_round::{Turn, turn}, row_stop::{self, Stand}};

#[path = "point_settling_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod point_settling_step;
use point_settling_step as step;

pub fn point_resolver(
    bounds: TemporalBounds,
    clamp_valid_time: bool,
    basis: Option<Basis>,
) -> Result<Option<AsOfResolver>> {
    match basis {
        Some(basis) => AsOfResolver::new_with_basis(bounds, clamp_valid_time, basis),
        None => Ok(AsOfResolver::new(bounds, clamp_valid_time)),
    }
}

/// The order in which a point read resolves the versions of one row: newest first.
pub fn resolution_order(header: EventHeader) -> impl Ord { (Reverse(header.precedence()), header.valid_time.lower()) }

#[derive(Clone, Default)]
struct Row {
    /// The versions offered, down to the one that stops the read.
    held: Vec<EventHeader>,
    /// The version at which the resolver stops. A version read later can only move it to a newer one.
    stop: Option<EventHeader>,
    unresolved: bool,
}

impl Row {
    fn settle_versions(&mut self, resolver: &mut AsOfResolver) {
        self.held.sort_unstable_by_key(|header| resolution_order(*header));
        let found = self.held.iter().find(|header| {
            step::stops_search(resolver.resolve(**header).map(|flow| flow.is_continue()))
        }).copied();
        let Some(found) = found else { return; };
        if !row_stop::counts(true, stand(found), self.stop.map(stand)) { return; }
        self.stop = Some(found);
        self.held.retain(|header| row_stop::counts(true, stand(*header), Some(stand(found))));
    }

    /// The row, where a version was offered since it was settled. It counts as settled from here on.
    fn take_unresolved(&mut self) -> Option<&mut Self> { step::take_pending(&mut self.unresolved).then_some(self) }
}

#[derive(Clone)]
pub struct PointSettling {
    snapshot: Snapshot,
    bounds: TemporalBounds,
    clamp_valid_time: bool,
    basis: Option<Basis>,
    rows: BTreeMap<Iid, Row>,
}

/// A page that a point read may need.
pub struct SoughtPage {
    pub page: usize,
    /// The asked rows that it may hold.
    pub iids: Vec<Iid>,
    /// The greatest system time of its versions, where it is known.
    pub newest: Option<Timestamp>,
}

impl PointSettling {
    /// The read of `iids` in `snapshot`. None where the bounds are not one valid and one system time.
    pub fn new(snapshot: &Snapshot, bounds: TemporalBounds, clamp_valid_time: bool, basis: Option<Basis>, iids: impl IntoIterator<Item = Iid>) -> Result<Option<Self>> {
        Ok(point_resolver(bounds, clamp_valid_time, basis)?.map(|_| Self {
            snapshot: snapshot.clone(), bounds, clamp_valid_time, basis, rows: iids.into_iter().map(|iid| (iid, Row::default())).collect(),
        }))
    }

    /// The same read of `iids` in one file: it knows where each row stops, and none of the versions held.
    pub fn of_file(&self, iids: &BTreeSet<Iid>) -> Self {
        let rows = iids.iter().map(|iid| (*iid, Row { stop: self.stop(*iid), ..Row::default() })).collect();
        Self { snapshot: self.snapshot.clone(), bounds: self.bounds, clamp_valid_time: self.clamp_valid_time, basis: self.basis, rows }
    }

    fn stop(&self, iid: Iid) -> Option<EventHeader> { self.rows.get(&iid).and_then(|row| row.stop) }

    /// Adds a version, which counts from the next [`Self::settle`] on.
    pub fn offer(&mut self, header: EventHeader) {
        if !self.keeps(header) { return; }
        if let Some(row) = self.rows.get_mut(&header.iid) {
            row.held.push(header);
            row.unresolved = true;
        }
    }

    /// Finds where the read of each row stops among the versions offered.
    pub fn settle(&mut self) -> Result<()> {
        for row in self.rows.values_mut().flat_map(Row::take_unresolved) {
            let Some(mut resolver) = point_resolver(self.bounds, self.clamp_valid_time, self.basis)? else { return Ok(()); };
            row.settle_versions(&mut resolver);
        }
        Ok(())
    }

    /// Whether the answer may depend on `header`. A version above the cut of the snapshot counts for nothing, also where it
    /// has the system time of the cut, and an erase counts from any version.
    pub fn keeps(&self, header: EventHeader) -> bool {
        row_stop::counts(self.snapshot.admits_event_position(&header), stand(header), self.stop(header.iid).map(stand))
    }

    /// Whether a file whose last position is `last` may hold a version of `iid` that the answer depends on.
    pub fn takes_file(&self, iid: Iid, last: Option<Version>) -> bool { file_reaches(self.stop(iid), last) }

    /// Whether a page with these bounds may hold a version that counts at the cut. An erase after the cut still counts.
    pub fn admits(&self, times: Option<TemporalSummary>) -> bool {
        step::page_counts(times.map(|times| (times.min_system_from.0, times.may_hold_erase())), self.bounds.system_time.upper().0)
    }

    /// The asked rows between `lower` and `upper`.
    pub fn within(&self, lower: Iid, upper: Iid) -> Vec<Iid> {
        if step::is_inverted(u128::from_be_bytes(lower.0), u128::from_be_bytes(upper.0)) { return self.rows.keys().copied().collect(); }
        self.rows.range(lower..=upper).map(|(iid, _)| *iid).collect()
    }

    fn page_turn(&self, page: &SoughtPage, asked: &mut BTreeSet<Iid>) -> Turn {
        let open: Vec<Iid> = page.iids.iter().copied().filter(|iid| page_reaches(self.stop(*iid), page.newest)).collect();
        let decision = turn(!open.is_empty(), open.iter().any(|iid| asked.contains(iid)));
        asked.extend(open);
        decision
    }

    /// Takes from `unread`, whose newest page comes first, the pages to read next. No two of them may hold one open row, and
    /// there is one as long as a page may hold an open row. A page that adds to no open row is dropped, since a row that
    /// stopped stays stopped.
    pub fn next_round(&self, unread: &mut Vec<SoughtPage>) -> Vec<SoughtPage> {
        let mut asked = BTreeSet::new();
        let mut round = Vec::new();
        let mut later = Vec::new();
        for page in std::mem::take(unread) {
            match self.page_turn(&page, &mut asked) {
                Turn::Dropped => continue,
                Turn::Now => round.push(page),
                Turn::Later => later.push(page),
            }
        }
        *unread = later;
        round
    }
}

fn stand(header: EventHeader) -> Stand {
    let (time, order) = header.precedence();
    (time.0, order)
}

/// Whether two of `pages` may hold one row, so that their order matters.
pub fn share_a_row(pages: &[SoughtPage]) -> bool {
    let mut seen = BTreeSet::new();
    pages.iter().flat_map(|page| &page.iids).any(|iid| step::is_repeated(seen.insert(*iid)))
}

#[cfg(test)]
mod tests {
    use std::ops::ControlFlow;
    use rtdb_storage_encoding::{position::TxId, time::{EventOp, EventPosition}};
    use rtdb_value::time::Interval;

    use super::*;

    const NOW: i64 = 50;

    fn version(row: u8, at: i64, valid: (i64, i64), op: EventOp) -> EventHeader {
        EventHeader {
            iid: Iid([row; 16]), system_from: Timestamp(at), commit_position: 0, op,
            position: Some(EventPosition { transaction: TxId(at), ordinal: 0 }),
            valid_time: if op == EventOp::Erase { Interval::ALL } else { Interval::from_micros(valid.0, valid.1).unwrap() },
        }
    }

    fn at(valid: i64, system: i64) -> TemporalBounds {
        TemporalBounds { valid_time: Interval::at(Timestamp(valid)).unwrap(), system_time: Interval::at(Timestamp(system)).unwrap() }
    }

    fn settling(bounds: TemporalBounds, rows: impl IntoIterator<Item = u8>) -> PointSettling {
        let snapshot = Snapshot::new(Default::default(), Default::default(),
            std::sync::Arc::new(rtdb_fold_persisted::live::LiveIndex::new(None, Default::default())), rtdb_keys::memory::lineage_keys());
        PointSettling::new(&snapshot, bounds, false, None, rows.into_iter().map(|row| Iid([row; 16]))).unwrap().unwrap()
    }

    /// The version that a read shows of the rows in `headers` that belong to `row`, and in which bounds.
    fn answer(bounds: TemporalBounds, row: u8, headers: &[EventHeader]) -> Option<(EventHeader, TemporalBounds)> {
        let mut headers: Vec<_> = headers.iter().copied().filter(|header| header.iid == Iid([row; 16])).collect();
        headers.sort_by_key(|header| resolution_order(*header));
        let mut resolver = point_resolver(bounds, false, None).unwrap().unwrap();
        for header in headers {
            if let ControlFlow::Break(shown) = resolver.resolve(header).unwrap() { return shown.map(|shown| (header, shown)); }
        }
        None
    }

    fn page(number: usize, headers: &[EventHeader]) -> SoughtPage {
        let iids: BTreeSet<Iid> = headers.iter().map(|header| header.iid).collect();
        SoughtPage { page: number, iids: iids.into_iter().collect(), newest: headers.iter().map(|header| header.system_from).max() }
    }

    /// Reads `pages` as a file is read, and returns the versions kept and how many pages were read.
    fn read(settling: &mut PointSettling, pages: &[Vec<EventHeader>]) -> (Vec<EventHeader>, usize) {
        let mut unread: Vec<_> = pages.iter().enumerate().map(|(number, headers)| page(number, headers)).collect();
        unread.sort_by_key(|page| Reverse(page.newest));
        let (mut kept, mut count) = (Vec::new(), 0);
        loop {
            let round = settling.next_round(&mut unread);
            if round.is_empty() { break; }
            for page in round {
                count += 1;
                for header in &pages[page.page] { settling.offer(*header); }
                settling.settle().unwrap();
                kept.extend(pages[page.page].iter().copied().filter(|header| settling.keeps(*header)));
            }
        }
        (kept, count)
    }

    #[test]
    fn one_page_answers_a_row_with_ten_thousand_versions_and_the_other_rows_stay_cheap() {
        let mut pages: Vec<Vec<EventHeader>> = (0..10).map(|page| {
            (0..1000).map(|n| version(200, 100 + page * 1000 + n, (100 + page * 1000 + n, i64::MAX), EventOp::Put)).collect()
        }).collect();
        pages.push((0..127).map(|row| version(row, 1, (0, i64::MAX), EventOp::Put)).collect());
        let mut settling = settling(at(20_000, 20_000), (0..127).chain([200]));
        let (kept, count) = read(&mut settling, &pages);
        assert_eq!((kept.len(), count), (128, 2));
        assert_eq!(settling.stop(Iid([200; 16])).unwrap().system_from, Timestamp(10_099));
        assert!(!settling.takes_file(Iid([200; 16]), Some(Version(10_098))));
        assert!(settling.takes_file(Iid([200; 16]), None), "a file under a cap names no last position");
    }

    #[test]
    fn a_newer_correction_of_another_time_stops_nothing() {
        let old = version(1, 10, (0, 100), EventOp::Put);
        let past = version(1, 20, (0, 40), EventOp::Put);
        let future = version(1, 30, (60, 100), EventOp::Delete);
        let pages = [vec![future], vec![past], vec![old]];
        let mut open = settling(at(NOW, 40), [1]);
        let (kept, count) = read(&mut open, &pages);
        assert_eq!(count, 3);
        let shown = answer(at(NOW, 40), 1, &kept).unwrap();
        assert_eq!((shown.0, shown.1.valid_time), (old, Interval::from_micros(40, 60).unwrap()));
    }

    #[test]
    fn an_erase_after_the_cut_is_read_and_a_put_after_it_is_not() {
        let settling = settling(at(NOW, 40), [1]);
        let times = |valid: (i64, i64), system| Some(TemporalSummary {
            min_valid_from: Timestamp(valid.0), max_valid_to: Timestamp(valid.1),
            min_system_from: Timestamp(system), max_system_from: Timestamp(system),
        });
        assert!(!settling.admits(times((0, i64::MAX), 41)));
        assert!(settling.admits(times((0, i64::MAX), 40)));
        assert!(settling.admits(times((i64::MIN, i64::MAX), 41)));
        assert!(settling.admits(None));
    }

    #[test]
    fn a_read_by_files_and_pages_answers_as_the_whole_history() {
        let mut seed = 0x9E37_79B9_7F4A_7C15_u64;
        let mut next = |below: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % below
        };
        for _ in 0..2000 {
            let history: Vec<EventHeader> = (1..=next(12) as i64).map(|position| {
                let op = match next(8) { 0 => EventOp::Erase, 1 | 2 => EventOp::Delete, _ => EventOp::Put };
                let from = next(80) as i64;
                // Two commits can share a system time.
                EventHeader { system_from: Timestamp(position / 2 * 10), ..version(next(3) as u8, position, (from, from + 1 + next(60) as i64), op) }
            }).collect();
            // A file under a cap says nothing of its last position.
            let capped = next(2) == 0;
            let mut files = vec![vec![Vec::new(); 3]; 3];
            for header in &history { files[next(3) as usize][next(3) as usize].push(*header); }
            let bounds = at(NOW, next(70) as i64);
            let mut whole = settling(bounds, 0..3);
            let mut kept = Vec::new();
            for (place, file) in files.iter().enumerate() {
                let last = file.iter().flatten().filter_map(|header| header.position).map(|position| Version(position.transaction.0 as u64)).max();
                let last = if capped && place == 0 { None } else { last };
                let open: BTreeSet<Iid> = (0..3).map(|row| Iid([row; 16])).filter(|iid| whole.takes_file(*iid, last)).collect();
                if open.is_empty() { continue; }
                let (read, _) = read(&mut whole.of_file(&open), &file.iter().filter(|page| !page.is_empty()).cloned().collect::<Vec<_>>());
                for header in &read { whole.offer(*header); }
                whole.settle().unwrap();
                kept.extend(read);
            }
            for row in 0..3 { assert_eq!(answer(bounds, row, &kept), answer(bounds, row, &history), "{history:?} at {bounds:?}"); }
        }
    }
}
