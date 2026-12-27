#[path = "scan_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod scan_step;

use std::{future::Future, ops::RangeInclusive, pin::Pin, task::{Context, Poll}};

use bytes::Bytes;
use futures::{Stream, StreamExt, stream::{self, BoxStream}};
use {logkeeper_contract::Lsn, logkeeper_proto::Tail};
use rtdb_value::error::Anomaly;

use super::{commitment::OpeningPurpose, SegmentLog, SegmentLogError, SegmentLogResult, ConsumedTo, PAGE_SIZE, Page, replay_order};
use replay_order::{Delivery, PageStart};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ScanError {
    /// The next requested position is below the retained floor.
    Trimmed { floor: Lsn },
    /// The page leaves the next requested position missing.
    Gap,
    /// The page supplies a position below the next requested one: the history moved backwards under the scan.
    Regressed,
    /// The underlying read failed or supplied invalid page bounds.
    Read(SegmentLogError),
}

#[derive(Debug)]
pub enum FindTxError {
    Scan(ScanError),
    Predicate(Anomaly),
}

type ScannedRecord = ((Lsn, Bytes), (Lsn, Lsn), Option<ConsumedTo>);

pub struct Records<'a> {
    scan: BoxStream<'a, Result<ScannedRecord, ScanError>>,
    floor: Option<Lsn>,
    head: Option<Lsn>,
    consumed: Option<ConsumedTo>,
}

impl Records<'_> {
    /// The retained floor observed by the read that supplied the most recent record.
    pub fn floor(&self) -> Option<Lsn> { self.floor }

    /// The greatest committed head evidenced by any record in this scan.
    pub fn head(&self) -> Option<Lsn> { self.head }

    /// The signed packet the most recent record ends. `None` inside a packet.
    pub fn consumed(&self) -> Option<ConsumedTo> { self.consumed }
}

impl Stream for Records<'_> {
    type Item = Result<(Lsn, Bytes), ScanError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        match std::task::ready!(this.scan.as_mut().poll_next(cx)) {
            Some(Ok((record, (floor, head), consumed))) => {
                this.consumed = consumed;
                this.floor = Some(floor);
                this.head = Some(Lsn(replay_order::observed_head(this.head.map(|seen| seen.0), head.0)));
                Poll::Ready(Some(Ok(record)))
            }
            Some(Err(error)) => Poll::Ready(Some(Err(error))),
            None => Poll::Ready(None),
        }
    }
}

impl SegmentLog {
    /// Reads the entire inclusive range in order, or stops at the first unreadable position.
    pub fn records(&self, range: RangeInclusive<Lsn>) -> Records<'_> {
        let (start, end) = range.into_inner();
        let Some(first) = scan_step::first_position(start.0, end.0) else {
            return Records { scan: stream::empty().boxed(), floor: None, head: None, consumed: None };
        };
        records_from(Demand::Through(Lsn(first)..=end), move |stood, from, limit| {
            debug_assert!(scan_step::request_matches(first, end.0, from.0, limit, PAGE_SIZE));
            self.page(stood, from, limit, OpeningPurpose::Read)
        })
    }

    /// Reads the ordered replay input after keeper verification and record custody.
    /// The caller checks predecessor admission before using the trust carrier's body.
    pub fn records_for_replay(&self, range: RangeInclusive<Lsn>) -> Records<'_> {
        records_from(Demand::Through(range), |stood, from, limit| self.page(stood, from, limit, OpeningPurpose::OrderedReplay))
    }

    /// Only an empty page below an unpromised position can end a tail probe.
    pub(super) fn probe_for_replay(&self, at: Lsn) -> Records<'_> {
        records_from(Demand::Probe(at), |stood, from, limit| self.page(stood, from, limit, OpeningPurpose::OrderedReplay))
    }

    /// Finds the first record the transaction predicate accepts.
    pub async fn find_tx(
        &self, range: RangeInclusive<Lsn>, predicate: impl FnMut(Lsn, &[u8]) -> rtdb_value::error::Result<bool>,
    ) -> Result<Option<Lsn>, FindTxError> {
        find_tx(self.records(range), predicate).await
    }
}

async fn find_tx(
    mut records: Records<'_>, mut predicate: impl FnMut(Lsn, &[u8]) -> rtdb_value::error::Result<bool>,
) -> Result<Option<Lsn>, FindTxError> {
    while let Some(record) = records.next().await {
        let (at, bytes) = record.map_err(FindTxError::Scan)?;
        if predicate(at, &bytes).map_err(FindTxError::Predicate)? {
            return Ok(Some(at));
        }
    }
    Ok(None)
}

struct ScanPage {
    floor: Lsn,
    head: Lsn,
    records: std::vec::IntoIter<(Lsn, Bytes)>,
    ends: std::vec::IntoIter<Option<ConsumedTo>>,
    tail: Option<Tail>,
}

enum Demand {
    Through(RangeInclusive<Lsn>),
    Probe(Lsn),
}

fn records_from<'a, Read, Reading>(demand: Demand, read: Read) -> Records<'a>
where
    Read: FnMut(Option<Tail>, Lsn, usize) -> Reading + Send + 'a,
    Reading: Future<Output = SegmentLogResult<Page>> + Send + 'a,
{
    let (range, probe) = match demand {
        Demand::Through(range) => (range, false),
        Demand::Probe(at) => (at..=at, true),
    };
    let (start, end) = range.into_inner();
    let cursor = scan_step::first_position(start.0, end.0).map(Lsn);
    let scan = stream::try_unfold((read, cursor, None::<ScanPage>), move |(mut read, cursor, mut page)| async move {
        let Some(expected) = cursor else { return Ok(None) };
        if super::record_step::needs_page(page.as_ref().map(|page| page.records.len())) {
            let limit = replay_order::page_limit(expected.0, end.0, PAGE_SIZE);
            let stood = page.as_ref().and_then(|page| page.tail);
            let next = scan_answer(read(stood, expected, limit).await, expected)?;
            let Some(accepted) = start_page(next, expected, probe)? else { return Ok(None) };
            page = Some(accepted);
        }
        let Some(current) = page.as_mut() else { return Err(ScanError::Gap) };
        let (record, cursor) = deliver_record(current, expected, end)?;
        Ok(Some((record, (read, cursor, page))))
    });
    Records { scan: scan.boxed(), floor: None, head: None, consumed: None }
}

fn scan_answer(answer: SegmentLogResult<Page>, expected: Lsn) -> Result<Page, ScanError> {
    match answer {
        Ok(next) => Ok(next),
        Err(SegmentLogError::Trimmed { base: floor }) => Err(ScanError::Trimmed { floor }),
        Err(error @ SegmentLogError::Extension { at, .. }) => Err(replay_order::refusal(
            expected.0, at.0, ScanError::Read(error), ScanError::Regressed, ScanError::Gap,
        )),
        Err(error) => Err(ScanError::Read(error)),
    }
}

fn start_page(next: Page, expected: Lsn, probe: bool) -> Result<Option<ScanPage>, ScanError> {
    match replay_order::page_start(next.floor.0, next.head.0, expected.0, probe, next.active, next.records.is_empty()) {
        PageStart::Corrupted => return Err(ScanError::Read(SegmentLogError::Corrupted)),
        PageStart::Trimmed => return Err(ScanError::Trimmed { floor: next.floor }),
        PageStart::ProbeEnd => return Ok(None),
        PageStart::Gap => return Err(ScanError::Gap),
        PageStart::Read => {}
    }
    // A page's head is the commit evidence of the quorum that answered its read, which another quorum, or a
    // keeper restarted since, can report lower (Logkeeper K7). Every record already supplied stays committed;
    // a page whose evidence stops below the next position supplies no record there and ends the scan in `Gap`.
    Ok(Some(ScanPage { floor: next.floor, head: next.head, records: next.records.into_iter(), ends: next.ends.into_iter(), tail: next.tail }))
}

fn deliver_record(current: &mut ScanPage, expected: Lsn, end: Lsn) -> Result<(ScannedRecord, Option<Lsn>), ScanError> {
    let Some((at, bytes)) = current.records.next() else { return Err(ScanError::Gap) };
    let (payload, cursor) = match replay_order::deliver(current.floor.0, current.head.0, end.0, expected.0, at.0, bytes) {
        Delivery::Regressed => return Err(ScanError::Regressed),
        Delivery::Gap => return Err(ScanError::Gap),
        Delivery::Corrupted => return Err(ScanError::Read(SegmentLogError::Corrupted)),
        Delivery::Record(payload, next) => (payload, next.map(Lsn)),
    };
    let bounds = (current.floor, current.head);
    let consumed = current.ends.next().flatten();
    Ok((((at, payload), bounds, consumed), cursor))
}

#[cfg(test)]
mod tests {
    use std::{collections::VecDeque, future::ready};

    use super::*;

    fn page(floor: u64, head: u64, positions: &[u64]) -> SegmentLogResult<Page> {
        Ok(Page {
            floor: Lsn(floor),
            head: Lsn(head),
            active: true,
            records: positions.iter().map(|&at| (Lsn(at), Bytes::from_static(b"frame"))).collect(),
            ends: Vec::new(),
            tail: None,
        })
    }

    fn scan(start: u64, end: u64, pages: impl IntoIterator<Item = (u64, SegmentLogResult<Page>)>) -> Records<'static> {
        let mut pages: VecDeque<_> = pages.into_iter().collect();
        records_from(Demand::Through(Lsn(start)..=Lsn(end)), move |_, at, limit| {
            let (expected, answer) = pages.pop_front().expect("only the requested pages are read");
            assert_eq!(at, Lsn(expected));
            assert!(scan_step::request_matches(start, end, at.0, limit, PAGE_SIZE));
            assert_eq!(limit, (end - expected).min(PAGE_SIZE as u64 - 1) as usize + 1);
            ready(answer)
        })
    }

    #[tokio::test]
    async fn record_scan_crosses_pages_and_stops_at_the_inclusive_end() {
        let mut records = scan(2, 4, [(2, page(1, 3, &[2, 3])), (4, page(4, 5, &[4, 5]))]);
        assert_eq!(records.next().await.unwrap().unwrap().0, Lsn(2));
        assert_eq!(records.floor(), Some(Lsn(1)));
        assert_eq!(records.next().await.unwrap().unwrap().0, Lsn(3));
        assert_eq!(records.next().await.unwrap().unwrap().0, Lsn(4));
        assert_eq!(records.floor(), Some(Lsn(4)));
        assert!(records.next().await.is_none());
    }

    #[tokio::test]
    async fn resumed_extension_must_name_the_first_unread_occurrence() {
        let extension = |at| SegmentLogError::Extension { at: Lsn(at), kind: super::super::ExtensionKind::Frame };
        for (at, refusal) in [
            (5, ScanError::Regressed),
            (6, ScanError::Read(extension(6))),
            (7, ScanError::Gap),
        ] {
            let mut records = scan(4, 7, [(4, page(4, 7, &[4])), (5, page(4, 7, &[5])), (6, Err(extension(at)))]);
            for slot in [4, 5] {
                assert_eq!(records.next().await, Some(Ok((Lsn(slot), Bytes::from_static(b"frame")))));
            }
            assert_eq!(records.next().await, Some(Err(refusal)));
            assert!(records.next().await.is_none());
        }
    }

    #[tokio::test]
    async fn record_scan_handles_an_empty_range_and_the_last_lsn() {
        assert!(scan(2, 1, []).next().await.is_none());
        let last = u64::MAX;
        let mut records = scan(last, last, [(last, page(1, last, &[last]))]);
        assert_eq!(records.next().await.unwrap().unwrap().0, Lsn(last));
        assert!(records.next().await.is_none());
    }

    #[tokio::test]
    async fn record_scan_limits_full_then_singleton_requests_at_the_last_lsn() {
        let last = u64::MAX;
        let first = last - PAGE_SIZE as u64;
        let page_positions = (first..last).collect::<Vec<_>>();
        let mut records = scan(first, last, [
            (first, page(first, last, &page_positions)),
            (last, page(first, last, &[last])),
        ]);
        for expected in first..=last {
            assert_eq!(records.next().await.unwrap().unwrap().0, Lsn(expected));
        }
        assert!(records.next().await.is_none());
    }

    #[tokio::test]
    async fn one_page_carries_a_whole_verified_window() {
        let end = logkeeper_contract::MAX_APPEND_RECORDS as u64;
        let positions = (1..=end).collect::<Vec<_>>();
        let mut records = scan(1, end, [(1, page(1, end, &positions))]);
        for expected in 1..=end {
            assert_eq!(records.next().await.unwrap().unwrap().0, Lsn(expected));
        }
        assert!(records.next().await.is_none());
    }

    #[tokio::test]
    async fn an_outage_after_a_short_page_resumes_at_the_first_unread_position() {
        let mut records = scan(1, 4, [(1, page(1, 4, &[1, 2])), (3, page(1, 4, &[3, 4]))]);
        for expected in 1..=4 {
            assert_eq!(records.next().await.unwrap().unwrap().0, Lsn(expected));
        }
        assert!(records.next().await.is_none());
        let mut records = scan(1, 4, [(1, page(1, 4, &[1, 2])), (3, Err(SegmentLogError::Unavailable))]);
        for expected in 1..=2 {
            assert_eq!(records.next().await.unwrap().unwrap().0, Lsn(expected));
        }
        assert_eq!(records.next().await, Some(Err(ScanError::Read(SegmentLogError::Unavailable))));
        assert!(records.next().await.is_none());
    }

    #[tokio::test]
    async fn record_scan_reports_the_floor_that_overtook_it() {
        let mut records = scan(1, 3, [(1, page(1, 3, &[1])), (2, Err(SegmentLogError::Trimmed { base: Lsn(3) }))]);
        assert!(matches!(records.next().await, Some(Ok((Lsn(1), _)))));
        assert_eq!(records.next().await, Some(Err(ScanError::Trimmed { floor: Lsn(3) })));
        assert!(records.next().await.is_none());
        let mut records = scan(2, 3, [(2, page(3, 3, &[3]))]);
        assert_eq!(records.next().await, Some(Err(ScanError::Trimmed { floor: Lsn(3) })));
    }

    #[tokio::test]
    async fn record_scan_refuses_to_skip_a_missing_position_or_an_empty_page() {
        for positions in [&[3][..], &[]] {
            let mut records = scan(1, 3, [(1, page(1, 3, &[1])), (2, page(1, 3, positions))]);
            assert!(matches!(records.next().await, Some(Ok((Lsn(1), _)))));
            assert_eq!(records.next().await, Some(Err(ScanError::Gap)));
            assert!(records.next().await.is_none());
        }
    }

    #[tokio::test]
    async fn record_scan_rejects_a_repeated_position() {
        let mut records = scan(1, 3, [(1, page(1, 3, &[1])), (2, page(1, 3, &[1, 2]))]);
        assert!(matches!(records.next().await, Some(Ok((Lsn(1), _)))));
        assert_eq!(records.next().await, Some(Err(ScanError::Regressed)));
        assert!(records.next().await.is_none());
    }

    #[tokio::test]
    async fn record_scan_reads_lower_commit_evidence_as_a_gap_not_a_regression() {
        let mut records = scan(1, 3, [(1, page(1, 3, &[1])), (2, page(1, 1, &[]))]);
        assert!(matches!(records.next().await, Some(Ok((Lsn(1), _)))));
        assert_eq!(records.next().await, Some(Err(ScanError::Gap)));
        assert!(records.next().await.is_none());
        let mut records = scan(1, 3, [(1, page(1, 3, &[1])), (2, page(1, 2, &[2])), (3, page(1, 3, &[3]))]);
        for at in 1..=3 {
            assert!(matches!(records.next().await, Some(Ok((Lsn(position), _))) if position == at));
            assert_eq!(records.head(), Some(Lsn(3)));
        }
        assert!(records.next().await.is_none());
    }

    /// `RTDB.Recovery.Tail.restoredTail` and `separating`: the tail after a checkpoint at 3, read at 7.
    #[tokio::test]
    async fn a_checkpoint_tail_keeps_its_ordinals_and_refuses_every_hole() {
        let mut records = scan(4, 7, [(4, page(3, 5, &[4, 5])), (6, page(3, 7, &[6, 7]))]);
        for at in 4..=7 {
            assert!(matches!(records.next().await, Some(Ok((Lsn(position), _))) if position == at));
        }
        assert!(records.next().await.is_none());
        for (second, kept, refusal) in [
            (page(3, 7, &[7]), &[][..], ScanError::Gap),
            (page(3, 6, &[6, 7]), &[6][..], ScanError::Read(SegmentLogError::Corrupted)),
            (page(3, 7, &[5]), &[][..], ScanError::Regressed),
            (page(7, 7, &[7]), &[][..], ScanError::Trimmed { floor: Lsn(7) }),
            (page(3, 5, &[]), &[][..], ScanError::Gap),
        ] {
            let mut records = scan(4, 7, [(4, page(3, 5, &[4, 5])), (6, second)]);
            for &at in [4, 5].iter().chain(kept) {
                assert!(matches!(records.next().await, Some(Ok((Lsn(position), _))) if position == at));
            }
            assert_eq!(records.next().await, Some(Err(refusal)));
            assert!(records.next().await.is_none());
        }
        let mut records = scan(4, 7, [(4, page(5, 7, &[5]))]);
        assert_eq!(records.next().await, Some(Err(ScanError::Trimmed { floor: Lsn(5) })));
    }

    #[tokio::test]
    async fn only_an_empty_probe_below_the_requested_position_can_finish_early() {
        let probe = |head, positions: &'static [u64]| records_from(Demand::Probe(Lsn(4)), move |_, at, limit| {
            assert_eq!((at, limit), (Lsn(4), 1));
            ready(page(1, head, positions))
        });
        assert!(probe(3, &[]).next().await.is_none());
        assert_eq!(probe(4, &[]).next().await, Some(Err(ScanError::Gap)));
        assert_eq!(probe(5, &[5]).next().await, Some(Err(ScanError::Gap)));
        assert_eq!(scan(4, 4, [(4, page(1, 3, &[]))]).next().await, Some(Err(ScanError::Gap)));
    }

    #[tokio::test]
    async fn replacement_seal_cannot_end_an_active_probe() {
        let probe = |head, positions: &'static [u64]| records_from(Demand::Probe(Lsn(4)), move |_, _, _| {
            ready(page(1, head, positions).map(|p| Page { active: false, ..p }))
        });
        let mut missing = probe(3, &[]);
        assert_eq!(missing.next().await, Some(Err(ScanError::Gap)));
        assert!(missing.next().await.is_none());
        let mut present = probe(4, &[4]);
        assert_eq!(present.next().await.unwrap().unwrap().0, Lsn(4));
        assert!(present.next().await.is_none());
    }

    #[tokio::test]
    async fn malformed_bounds_and_trim_take_precedence_over_an_empty_probe() {
        let probe = |floor, head| records_from(Demand::Probe(Lsn(4)), move |_, _, _| ready(page(floor, head, &[])));
        let corrupt = Some(Err(ScanError::Read(SegmentLogError::Corrupted)));
        assert_eq!(probe(0, 3).next().await, corrupt);
        assert_eq!(probe(5, 3).next().await, corrupt);
        assert_eq!(probe(5, 4).next().await, Some(Err(ScanError::Trimmed { floor: Lsn(5) })));
        assert!(probe(4, 3).next().await.is_none());
    }

    #[tokio::test]
    async fn record_scan_preserves_read_failures_and_refuses_uncommitted_records() {
        let mut records = scan(1, 1, [(1, Err(SegmentLogError::Unavailable))]);
        assert_eq!(records.next().await, Some(Err(ScanError::Read(SegmentLogError::Unavailable))));
        let mut records = scan(1, 1, [(1, page(1, 0, &[1]))]);
        assert_eq!(records.next().await, Some(Err(ScanError::Read(SegmentLogError::Corrupted))));
    }

    #[tokio::test]
    async fn record_scan_finds_the_first_match_without_searching_past_a_gap() {
        let mut matches = Vec::new();
        let found = find_tx(scan(1, 3, [(1, page(1, 3, &[1, 2]))]), |at, _| {
            matches.push(at);
            Ok(at == Lsn(2))
        }).await.unwrap();
        assert_eq!(found, Some(Lsn(2)));
        assert_eq!(matches, [Lsn(1), Lsn(2)]);
        let found = find_tx(scan(1, 3, [(1, page(1, 3, &[1, 3]))]), |at, _| Ok(at == Lsn(3))).await;
        assert!(matches!(found, Err(FindTxError::Scan(ScanError::Gap))));
        let found = find_tx(scan(1, 2, [(1, page(1, 2, &[1, 2]))]), |_, _| Ok(false)).await.unwrap();
        assert_eq!(found, None);
    }
}
