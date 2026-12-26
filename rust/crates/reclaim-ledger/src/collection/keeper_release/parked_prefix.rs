//! A parked prefix needs both the exact ancestry and the absence of a competing
//! or unsettled copy. A provider lists rows in arbitrary order. Follow immutable
//! predecessor identities first, then inspect every copy in a fresh listing.

use std::collections::BTreeSet;

use rtdb_blob::ListingWalk;
use rtdb_unit_store::collection_kind::CollectionKind;
use rtdb_value::error::Result;
use uuid::Uuid;

use super::{CollectionKey, CollectionRecords, DepartureProgress, KEEPER_RELEASES_PER_PASS, SegmentRetirement};
use super::super::{frontier, malformed_retirement};

pub(super) struct ParkedPrefix {
    barrier: Barrier,
    phase: Phase,
}

#[derive(Clone, Copy)]
struct Barrier {
    id: u128,
    base: u64,
    end: u64,
}

enum Phase {
    Links(Path),
    Copies {
        links: usize,
        walk: ListingWalk,
        window: Names,
    },
}

/// One backwards ancestry, including any number of equal empty spans.
struct Path {
    id: u128,
    end: u64,
    count: usize,
    anchor: u128,
}

enum Step { Start, Parent, Gap }

impl Path {
    fn new(id: u128, end: u64) -> Self {
        Self { id, end, count: 0, anchor: id }
    }

    /// The barrier needs settlement on every link and its exact first span.
    /// A later overflowing tail needs only the ancestry check.
    async fn step(&mut self, ledger: &CollectionRecords<'_>, database: Uuid, barrier: Option<Barrier>) -> Result<Step> {
        let key = CollectionKey::SegmentRetirement { database, segment: Uuid::from_u128(self.id) }.encode()?;
        let Some((bytes, _)) = ledger.store.get_tagged(&key).await? else { return Ok(Step::Gap) };
        let row = SegmentRetirement::decode(&bytes)?;
        let span = row.extent;
        if span.end != self.end { return Ok(Step::Gap); }
        if let Some(tip) = barrier {
            if row.state.deadline().is_none() || span.end == u64::MAX || (self.count == 0 && span.base != tip.base) {
                return Ok(Step::Gap);
            }
        }
        self.count = self.count.checked_add(1).ok_or_else(malformed_retirement)?;
        if span.begins_log { return Ok(Step::Start); }
        let Some(parent) = span.predecessor else { return Ok(Step::Gap) };
        // Empty predecessors need not lower the position. Brent's doubling
        // intervals detect cycles of immutable names without retaining a chain.
        if self.count.is_power_of_two() { self.anchor = self.id; }
        if parent == self.anchor { return Ok(Step::Gap); }
        self.id = parent;
        self.end = span.base - 1; // decode requires a positive base.
        Ok(Step::Parent)
    }
}

/// Keys and proposed successors are separately unique. The starting link
/// claims the sole successor of None. An unknown ancestry claims no edge.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Name {
    Segment(u128),
    Successor(Option<u128>),
}

/// Keep the lowest page of names beyond a fixed boundary. If a name is
/// evicted, the boundary never advances past it. A fresh complete listing
/// examines the next window, independent of provider order or pagination.
#[derive(Default)]
struct Names {
    after: Option<Name>,
    keys: BTreeSet<Name>,
    overflow: bool,
    rows: usize,
    exact: bool,
    tails: Vec<Path>,
}

impl Names {
    fn accept(&mut self, key: Name) -> bool {
        if self.after.is_some_and(|after| key <= after) { return true; }
        if !self.keys.insert(key) { return false; }
        if self.keys.len() > 2 * KEEPER_RELEASES_PER_PASS {
            self.keys.pop_last();
            self.overflow = true;
        }
        true
    }

    fn observe(&mut self, barrier: Barrier, id: u128, row: SegmentRetirement) -> bool {
        let span = row.extent;
        let link = frontier::Link {
            id, base: span.base, end: span.end, begins_log: span.begins_log, predecessor: span.predecessor,
        };
        if frontier::holds_barrier(link, row.state.deadline().is_some(), barrier.id, barrier.base, barrier.end) {
            return false;
        }
        if id == barrier.id {
            if self.exact || span.base != barrier.base || span.end != barrier.end { return false; }
            self.exact = true;
        }
        if !self.accept(Name::Segment(id)) { return false; }
        if span.begins_log || span.predecessor.is_some() {
            if !self.accept(Name::Successor(span.predecessor)) { return false; }
            // linked_indices stops at a gap before computing the next end.
            // Only a connected tail can overflow that computation.
            if span.end == u64::MAX { self.tails.push(Path::new(id, span.end)); }
        }
        let Some(count) = self.rows.checked_add(1) else { return false };
        self.rows = count;
        true
    }

    fn finish(&mut self, links: usize) -> DepartureProgress {
        if !self.exact || self.rows < links { return DepartureProgress::Waiting; }
        // Every settled link read before this listing is present throughout
        // it (X-24). The journal can only refine unknown ancestry and retains
        // settled rows until disposal. Equality leaves no room for a duplicate,
        // disconnected copy or rival successor, even for equal empty spans.
        if self.rows == links || !self.overflow { return DepartureProgress::Complete; }
        let after = self.keys.last().copied();
        *self = Self { after, ..Self::default() };
        DepartureProgress::More
    }
}

impl ParkedPrefix {
    pub(super) fn new(id: u128, base: u64, end: u64) -> Self {
        Self {
            barrier: Barrier { id, base, end },
            phase: Phase::Links(Path::new(id, end)),
        }
    }

    /// One visit reads at most a page of predecessor rows or one listing
    /// page. The only history retained by a listing is its continuation guard.
    pub(super) async fn advance(&mut self, ledger: &CollectionRecords<'_>, database: Uuid) -> Result<DepartureProgress> {
        match &mut self.phase {
            Phase::Links(path) => {
                for _ in 0..KEEPER_RELEASES_PER_PASS {
                    match path.step(ledger, database, Some(self.barrier)).await? {
                        Step::Gap => return Ok(DepartureProgress::Waiting),
                        Step::Parent => {}
                        Step::Start => {
                            self.phase = Phase::Copies {
                                links: path.count, walk: ListingWalk::begin(), window: Names::default(),
                            };
                            break;
                        }
                    }
                }
                Ok(DepartureProgress::More)
            }
            Phase::Copies { links, walk, window } => {
                if window.tails.is_empty() {
                    let directory = CollectionKind::SegmentRetirement.of(database)?.into_key();
                    let page = ledger.store.list_page(&directory, walk.asks().flatten(), KEEPER_RELEASES_PER_PASS).await?;
                    walk.advance(page.next, Some(&directory))?;
                    for row in ledger.segment_rows(database, &page.entries).await {
                        let (id, row) = row?;
                        if !window.observe(self.barrier, id.as_u128(), row) {
                            return Ok(DepartureProgress::Waiting);
                        }
                    }
                } else {
                    for _ in 0..KEEPER_RELEASES_PER_PASS {
                        let Some(path) = window.tails.last_mut() else { break };
                        match path.step(ledger, database, None).await? {
                            Step::Start => return Ok(DepartureProgress::Waiting),
                            Step::Parent => {}
                            Step::Gap => { window.tails.pop(); }
                        }
                    }
                }
                if walk.asks().is_some() || !window.tails.is_empty() { return Ok(DepartureProgress::More); }
                let progress = window.finish(*links);
                if progress == DepartureProgress::More { *walk = ListingWalk::begin(); }
                Ok(progress)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::collection::{SegmentExtent, journal_tiles_predecessor_prefix};
    use rtdb_log::WitnessedDeadline;

    const DB: Uuid = Uuid::from_u128(41);

    async fn record(ledger: &CollectionRecords<'_>, id: u128, span: SegmentExtent, settled: bool) {
        let segment = Uuid::from_u128(id);
        ledger.record_outstanding_segment_drop(DB, segment, span).await.unwrap();
        if settled {
            ledger.settle_segment_drop(DB, segment, span, WitnessedDeadline::from_micros(10)).await.unwrap();
        }
    }

    async fn agrees(ledger: &CollectionRecords<'_>, barrier: Barrier, expected: bool) {
        let rows = ledger.segment_retirements(DB).await.unwrap();
        let id = Uuid::from_u128(barrier.id);
        assert_eq!(journal_tiles_predecessor_prefix(&rows, id, barrier.base, barrier.end), expected);
        let mut prefix = ParkedPrefix::new(barrier.id, barrier.base, barrier.end);
        for _ in 0..16 {
            match prefix.advance(ledger, DB).await.unwrap() {
                DepartureProgress::More => {}
                result => {
                    assert_eq!(result == DepartureProgress::Complete, expected);
                    return;
                }
            }
        }
        panic!("prefix traversal did not finish")
    }

    #[tokio::test]
    async fn successive_empty_links_and_late_contenders_cross_page_boundaries() {
        let store = rtdb_unit_store::memory::units();
        let ledger = CollectionRecords::new(&store);
        let last = KEEPER_RELEASES_PER_PASS as u128 + 1;
        let barrier = Barrier { id: last, base: 50, end: 49 };
        for id in 1..=last {
            let span = SegmentExtent { base: 50, end: 49, begins_log: id == 1, predecessor: (id != 1).then_some(id - 1) };
            record(&ledger, id, span, true).await;
        }
        let mut proof = ParkedPrefix::new(last, 50, 49);
        assert_eq!(proof.advance(&ledger, DB).await.unwrap(), DepartureProgress::More);
        assert!(matches!(proof.phase, Phase::Links(Path { id: 1, .. })));
        agrees(&ledger, barrier, true).await;
        agrees(&ledger, Barrier { end: 50, ..barrier }, false).await;

        let later = SegmentExtent { base: 50, end: 52, begins_log: false, predecessor: Some(last) };
        record(&ledger, last + 1, later, false).await;
        agrees(&ledger, barrier, true).await;
        // The competing successor is beyond the first window. Neither copy
        // overlaps the barrier numerically, but two successors are ambiguous.
        record(&ledger, last + 2, later, true).await;
        agrees(&ledger, barrier, false).await;
    }

    #[tokio::test]
    async fn a_missing_predecessor_or_unsettled_empty_copy_holds_the_prefix() {
        let store = rtdb_unit_store::memory::units();
        let ledger = CollectionRecords::new(&store);
        let barrier = Barrier { id: 5, base: 7, end: 6 };
        let empty = SegmentExtent { base: 7, end: 6, begins_log: false, predecessor: Some(9) };
        record(&ledger, 5, empty, true).await;
        agrees(&ledger, barrier, false).await;
        record(&ledger, 9, SegmentExtent { base: 1, end: 6, begins_log: true, predecessor: None }, true).await;
        agrees(&ledger, barrier, true).await;
        record(&ledger, 6, SegmentExtent { predecessor: None, ..empty }, false).await;
        agrees(&ledger, barrier, false).await;
    }

    #[tokio::test]
    async fn only_a_connected_later_tail_can_overflow_the_successor() {
        for base in [8, 9] {
            let store = rtdb_unit_store::memory::units();
            let ledger = CollectionRecords::new(&store);
            let barrier = Barrier { id: 1, base: 1, end: 7 };
            record(&ledger, 1, SegmentExtent { base: 1, end: 7, begins_log: true, predecessor: None }, true).await;
            record(&ledger, 2, SegmentExtent { base, end: u64::MAX, begins_log: false, predecessor: Some(1) }, false).await;
            agrees(&ledger, barrier, base == 9).await;
        }
    }

    #[tokio::test]
    async fn empty_predecessor_cycles_cannot_supply_a_beginning() {
        let store = rtdb_unit_store::memory::units();
        let ledger = CollectionRecords::new(&store);
        for (id, parent) in [(7, 9), (9, 2), (2, 7)] {
            let empty = SegmentExtent { base: 1, end: 0, begins_log: false, predecessor: Some(parent) };
            record(&ledger, id, empty, true).await;
        }
        agrees(&ledger, Barrier { id: 7, base: 1, end: 0 }, false).await;
    }
}
