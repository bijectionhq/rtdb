//! The versions of one key a read at a cut sees, gathered from a seek's sources in whatever order they offer them.
//!
//! Newest first, a key's history at the cut is seen down to and including the first version after which no valid
//! instant is left that it and the newer versions do not cover, or down to its newest erase.
//! Every older version is superseded at the cut in each valid instant, or erased, so no answer at the cut reads it: a
//! read that keeps only these versions answers as one that keeps the whole retained history, and its cost per key
//! follows the key's visible timeline, not the number of times the key was written.

use std::borrow::Borrow;

use rtdb_format::event::StoredEvent;
use rtdb_value::time::{EventHeader, EventOp, Interval};
use rtdb_value::timestamp::Timestamp;

mod receipt;
mod selection;
mod start;

pub use receipt::ReceiptVersion;
pub(super) use receipt::selected_receipt;

/// Select the newest event covering the requested valid time before
/// the first erase at this system cut. Omit the system bound for a
/// history already filtered to the cut. Redactions and deletes still
/// occupy their positions and prevent fallback to an older version.
pub fn selected_event<E: Borrow<StoredEvent>>(
    events: &[E], valid_at: Timestamp, system_at: Option<Timestamp>,
) -> Option<&StoredEvent> {
    let winner = selection::select(events, valid_at.0, system_at.map(|t| t.0), |entry| {
        let event: &StoredEvent = entry.borrow();
        selection::Coordinate {
            system: event.system_from.0,
            lower: event.valid_time.lower().0,
            upper: event.valid_time.upper().0,
            erase: event.operation.erases_history(),
        }
    })?;
    Some(winner.borrow())
}

pub(super) trait HistoryEvent {
    fn header(&self) -> EventHeader;
}

impl HistoryEvent for StoredEvent {
    fn header(&self) -> EventHeader { self.header() }
}

/// One key's versions a read at its cut sees, newest first. Once it holds the version that settles the key, an older
/// version is not wanted: it is neither decoded from the live index nor charged.
#[derive(Debug)]
pub(super) struct VisibleHistory<E> {
    events: Vec<E>,
    settled: bool,
    /// The valid time the read asks for. The stop rule is the one every row read shares
    /// ([`rtdb_typed::changes::HistoryWindow`]).
    window: rtdb_typed::changes::HistoryWindow,
    /// The key's persisted versions are found by valid time, not by recency ([`Self::enter_closure`]); the older
    /// versions this history would otherwise want are read by the window's closure instead.
    closure: bool,
}

impl<E> Default for VisibleHistory<E> {
    fn default() -> Self { Self::within(rtdb_typed::changes::HistoryWindow::always()) }
}

impl<E> VisibleHistory<E> {
    /// The history a read over `window` needs.
    pub(super) fn within(window: rtdb_typed::changes::HistoryWindow) -> Self {
        Self { events: Vec::new(), settled: false, window, closure: false }
    }
}

impl<E: HistoryEvent> VisibleHistory<E> {
    /// Once the history covers every valid instant, only versions at or above this system time can affect it.
    pub(super) fn settled_system_from(&self) -> Option<Timestamp> {
        self.events.last().filter(|_| self.settled).map(|event| event.header().system_from)
    }

    /// The positions, in `headers` (newest first, every one admitted at the cut), of the versions a read over this
    /// history's window keeps when they alone settle it: the window's closure (`RTDB.Read.VisibleWindow.closure_sound`).
    /// `None` when they do not settle it, or the window is all of valid time: the read then takes the newest-first prefix.
    pub(super) fn live_closure(&self, headers: &[EventHeader]) -> Option<std::collections::BTreeSet<usize>> {
        let (from, to) = self.window.bounds();
        if from == i64::MIN && to == i64::MAX { return None; }
        let edits = headers.iter().map(|header| (valid_time(header.valid_time), header.op == EventOp::Erase));
        if !rtdb_typed::changes::HistoryWindow::settles(self.window.clone(), edits) { return None; }
        Some(rtdb_typed::changes::window_closure(&HeadersByValid(headers), from, to))
    }

    /// After the live segments: a history the live versions leave unsettled over a window narrower than all of valid
    /// time reads its persisted versions by valid time, through the window's closure. Answers whether it does.
    pub(super) fn enter_closure(&mut self) -> bool {
        let (from, to) = self.window.bounds();
        self.closure = !self.settled && !(from == i64::MIN && to == i64::MAX);
        self.closure
    }

    pub(super) fn in_closure(&self) -> bool { self.closure }

    pub(super) fn window_bounds(&self) -> (i64, i64) { self.window.bounds() }

    /// The versions held so far, newest first, leaving none.
    pub(super) fn take_events(&mut self) -> Vec<E> { std::mem::take(&mut self.events) }

    /// Ends a closure read with the versions it keeps, newest first.
    pub(super) fn finish_closure(&mut self, events: Vec<E>) {
        self.events = events;
        self.settled = true;
    }

    /// Whether a version with `header` could still be seen at the cut: any version while the history is unsettled, and
    /// after, only one newer than the version that settled it. A closure read takes no version offered by recency.
    pub(super) fn wants(&self, header: &EventHeader) -> bool {
        if self.closure { return false; }
        !self.settled || self.events.last().is_none_or(|last| header.precedence() > last.header().precedence())
    }

    /// Places `event`, which [`Self::wants`], among the held versions, and drops every version it leaves superseded.
    pub(super) fn insert(&mut self, event: E) {
        let order = event.header().precedence();
        let at = self.events.partition_point(|held| held.header().precedence() >= order);
        self.events.insert(at, event);
        self.settle();
    }

    pub(super) fn into_events(self) -> Vec<E> {
        self.events
    }

    /// Truncates the held versions after the first that settles the key for the read's window: an erase, or the
    /// version whose valid time, with the newer versions', covers the window.
    fn settle(&mut self) {
        let edits = self.events.iter().map(|event| {
            let header = event.header();
            (valid_time(header.valid_time), header.op == EventOp::Erase)
        });
        let mut window = self.window.clone();
        let mut needed = 0;
        for (valid, erases) in edits {
            needed += 1;
            if window.take(valid, erases) {
                self.events.truncate(needed);
                self.settled = true;
                return;
            }
        }
        self.settled = false;
    }
}

/// Merges `valid` into the disjoint, ascending intervals `covered` (the tests' reference answer).
#[cfg(test)]
fn cover(covered: &mut Vec<(Timestamp, Timestamp)>, valid: Interval) {
    if valid.is_empty() { return; }
    covered.push((valid.lower(), valid.upper()));
    covered.sort_unstable();
    let mut merged: Vec<(Timestamp, Timestamp)> = Vec::with_capacity(covered.len());
    for &(start, end) in covered.iter() {
        match merged.last_mut() {
            Some(last) if start <= last.1 => last.1 = last.1.max(end),
            _ => merged.push((start, end)),
        }
    }
    *covered = merged;
}

/// The row version a read over the window `[from, to)` shows at `from` and whose start `headers` (newest first) leaves
/// undecided, with the least instant it may still start at. A newer version that no longer stands in the window can be
/// the one the row starts after, so the versions read for the window alone do not decide the start. `None` when no such
/// version is left to look for.
pub(super) fn open_start(headers: &[EventHeader], from: i64, to: i64) -> Option<(i64, EventHeader)> {
    let index = HeadersByValid(headers);
    let (_, edges) = rtdb_typed::changes::window_edges(&index, from, to);
    let edge = edges.iter().find(|edge| edge.side == rtdb_typed::changes::EdgeSide::Before)?;
    let shown = headers[edge.position];
    if shown.op != EventOp::Put { return None; }
    let ended = edge.bound(&index).map(|position| edge.reach(HeadersByValid::valid_of(&headers[position])));
    start::undecided(edge.from, edge.to, ended).map(|start| (start, shown))
}

/// Headers newest first as a [`rtdb_typed::changes::ValidTimeIndex`]; an erase defines every instant.
pub(super) struct HeadersByValid<'h>(pub(super) &'h [EventHeader]);

impl HeadersByValid<'_> {
    pub(super) fn valid_of(header: &EventHeader) -> rtdb_typed::model::ValidTime {
        if header.op == EventOp::Erase { rtdb_typed::model::ValidTime::ALWAYS } else { valid_time(header.valid_time) }
    }

    fn newest_first(&self, than: usize, from: i64, to: i64) -> impl Iterator<Item = (usize, rtdb_typed::model::ValidTime)> + '_ {
        self.0.iter().take(than).map(Self::valid_of).enumerate()
            .filter(move |(_, valid)| from < to && valid.from < to && valid.to.is_none_or(|end| end > from))
    }
}

impl rtdb_typed::changes::ValidTimeIndex for HeadersByValid<'_> {
    fn valid(&self, position: usize) -> rtdb_typed::model::ValidTime { Self::valid_of(&self.0[position]) }
    fn meeting(&self, from: i64, to: i64) -> Vec<usize> {
        self.newest_first(usize::MAX, from, to).map(|(position, _)| position).collect()
    }
    fn earliest_newer_start(&self, than: usize, from: i64, to: i64) -> Option<usize> {
        self.newest_first(than, from, to).min_by_key(|(_, valid)| valid.from.max(from)).map(|(position, _)| position)
    }
    fn latest_newer_end(&self, than: usize, from: i64, to: i64) -> Option<usize> {
        self.newest_first(than, from, to).max_by_key(|(_, valid)| valid.to.unwrap_or(i64::MAX).min(to)).map(|(position, _)| position)
    }
}

/// A stored interval as the typed model spells it.
fn valid_time(valid: Interval) -> rtdb_typed::model::ValidTime {
    let to = valid.upper().0;
    rtdb_typed::model::ValidTime { from: valid.lower().0, to: (to != i64::MAX).then_some(to) }
}

#[cfg(test)]
mod tests {
    use std::borrow::Cow;
    use rtdb_format::event::StoredOperation;
    use rtdb_value::{id::Iid, position::TxId, time::EventPosition};

    use super::*;

    fn event(system_from: i64, valid: (i64, i64), operation: StoredOperation) -> StoredEvent {
        StoredEvent {
            admission: None,
            position: Some(EventPosition { transaction: TxId(system_from), ordinal: 0 }), origin: None, entity_key: None,
            iid: Iid::MIN, system_from: Timestamp(system_from), commit_position: 0,
            valid_time: Interval::from_micros(valid.0, valid.1).unwrap(), operation, recency: None,
        }
    }

    fn put(system_from: i64, valid: (i64, i64)) -> StoredEvent {
        event(system_from, valid, StoredOperation::Put(Default::default()))
    }

    const ALWAYS: (i64, i64) = (i64::MIN, i64::MAX);

    #[test]
    fn a_later_commit_position_can_displace_a_settled_unpositioned_put() {
        let earlier = StoredEvent { position: None, commit_position: 1, ..put(4, ALWAYS) };
        let later = StoredEvent { commit_position: 2, operation: StoredOperation::Redacted, ..earlier.clone() };
        assert_eq!(visible([earlier.clone(), later.clone()]), vec![later.clone()]);
        assert_eq!(visible([later.clone(), earlier]), vec![later]);
    }

    #[test]
    fn a_cut_selects_occupancy_before_the_reader_projects_its_answer() {
        let rows = [
            event(9, (2, 4), StoredOperation::Redacted),
            event(8, (3, 5), StoredOperation::DELETE),
            event(7, (0, 0), StoredOperation::Erase),
            put(6, ALWAYS),
        ];
        let borrowed: Vec<_> = rows.iter().map(Cow::Borrowed).collect();
        assert_eq!(selected_event(&rows, Timestamp(3), None), Some(&rows[0]));
        assert_eq!(selected_event(&borrowed, Timestamp(4), None), Some(&rows[1]));
        assert_eq!(selected_event(&rows, Timestamp(5), None), None);
        assert_eq!(selected_event(&borrowed, Timestamp(3), Some(Timestamp(7))), None);
        assert_eq!(selected_event(&rows, Timestamp(3), Some(Timestamp(6))), Some(&rows[3]));
    }

    /// What the seek returned before: every version, newest first.
    fn retained(mut events: Vec<StoredEvent>) -> Vec<StoredEvent> {
        events.sort_by_key(|event| std::cmp::Reverse(event.header().precedence()));
        events
    }

    fn visible(offered: impl IntoIterator<Item = StoredEvent>) -> Vec<StoredEvent> {
        let mut history = VisibleHistory::default();
        for event in offered {
            if history.wants(&event.header()) { history.insert(event); }
        }
        history.into_events()
    }

    fn times(events: &[StoredEvent]) -> Vec<i64> {
        events.iter().map(|event| event.system_from.0).collect()
    }

    /// The rows the adapter answers from a newest-first history: each put's valid slices no newer version covers,
    /// nothing below an erase, and the put visible at the cut's own instant.
    fn answered(events: &[StoredEvent], now: i64) -> (Vec<(i64, i64, i64)>, Option<i64>) {
        let mut covered: Vec<(Timestamp, Timestamp)> = Vec::new();
        let mut rows = Vec::new();
        for event in events {
            if let StoredOperation::Erase = event.operation { break; }
            let mut from = event.valid_time.lower();
            for &(start, end) in &covered {
                if end <= from { continue; }
                if start >= event.valid_time.upper() { break; }
                if start > from && matches!(event.operation, StoredOperation::Put(_)) { rows.push((event.system_from.0, from.0, start.0)); }
                from = from.max(end);
            }
            if from < event.valid_time.upper() && matches!(event.operation, StoredOperation::Put(_)) {
                rows.push((event.system_from.0, from.0, event.valid_time.upper().0));
            }
            cover(&mut covered, event.valid_time);
        }
        let at = events.iter().take_while(|event| !matches!(event.operation, StoredOperation::Erase))
            .find(|event| event.valid_time.contains(Timestamp(now)))
            .and_then(|event| matches!(event.operation, StoredOperation::Put(_)).then_some(event.system_from.0));
        (rows, at)
    }

    fn histories() -> Vec<Vec<StoredEvent>> {
        let counter = (1..=500).map(|time| put(time, ALWAYS)).collect::<Vec<_>>();
        vec![
            counter,
            vec![put(10, ALWAYS), event(20, ALWAYS, StoredOperation::DELETE), put(30, ALWAYS)],
            vec![put(10, ALWAYS), put(20, ALWAYS), event(30, ALWAYS, StoredOperation::DELETE)],
            vec![put(10, ALWAYS), event(20, ALWAYS, StoredOperation::Erase), put(30, ALWAYS), put(40, ALWAYS)],
            vec![put(10, ALWAYS), put(20, ALWAYS), event(30, ALWAYS, StoredOperation::Erase)],
            vec![put(10, ALWAYS), event(20, ALWAYS, StoredOperation::Redacted), put(30, (100, 200))],
            vec![put(10, (0, i64::MAX)), put(20, (50, i64::MAX)), put(30, (60, 70)), put(40, (i64::MIN, 0))],
            vec![put(10, ALWAYS), put(20, (5, 15)), event(30, (7, 9), StoredOperation::DELETE), put(40, (100, i64::MAX))],
            vec![put(10, (0, 10)), put(20, (20, 30))],
            vec![put(10, ALWAYS), put(20, (5, 5))],
        ]
    }

    #[test]
    fn a_hot_key_holds_only_its_newest_version() {
        let counter = (1..=500).map(|time| put(time, ALWAYS));
        assert_eq!(times(&visible(counter.clone())), vec![500], "offered oldest first");
        assert_eq!(times(&visible(counter.rev())), vec![500], "offered newest first");
    }

    #[test]
    fn a_settled_history_wants_no_older_version() {
        let mut history = VisibleHistory::default();
        history.insert(put(20, ALWAYS));
        assert!(!history.wants(&put(10, ALWAYS).header()));
        assert!(history.wants(&put(30, (0, 1)).header()), "a newer version may change what is seen");
        let mut erased = VisibleHistory::default();
        erased.insert(event(20, (0, 1), StoredOperation::Erase));
        assert!(!erased.wants(&put(10, ALWAYS).header()), "an erase ends the history");
        let mut open = VisibleHistory::default();
        open.insert(put(20, (0, 10)));
        assert!(open.wants(&put(10, ALWAYS).header()), "an older version still shows outside the newer one's valid time");
    }

    #[test]
    fn deletes_erasures_and_valid_time_answer_as_the_retained_history_in_any_offer_order() {
        for history in histories() {
            let whole = retained(history.clone());
            let expected = (answered(&whole, 65), answered(&whole, -1), answered(&whole, 150));
            let orders = [history.clone(), history.iter().rev().cloned().collect(), {
                let mut interleaved = history.clone();
                interleaved.rotate_left(history.len() / 2);
                interleaved
            }];
            for offered in orders {
                let kept = visible(offered);
                assert_eq!((answered(&kept, 65), answered(&kept, -1), answered(&kept, 150)), expected, "{:?}", times(&whole));
                assert!(times(&kept).iter().zip(times(&whole)).all(|(kept, whole)| *kept == whole), "a newest-first prefix");
            }
        }
    }

    #[test]
    fn an_erase_is_kept_as_the_last_version_so_reads_still_mask_by_it() {
        let kept = visible(vec![put(10, ALWAYS), event(20, (0, 1), StoredOperation::Erase), put(30, (0, 5))]);
        assert_eq!(times(&kept), vec![30, 20]);
        assert!(matches!(kept[1].operation, StoredOperation::Erase));
    }
}
