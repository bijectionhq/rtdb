//! The versions of one key a read at a cut sees, gathered from a seek's sources in whatever order they offer them.
//!
//! Newest first, a key's history at the cut is seen down to and including the first version after which no valid
//! instant is left that it and the newer versions do not cover, or down to its newest erase.
//! Every older version is superseded at the cut in each valid instant, or erased, so no answer at the cut reads it: a
//! read that keeps only these versions answers as one that keeps the whole retained history, and its cost per key
//! follows the key's visible timeline, not the number of times the key was written.

use std::borrow::Borrow;

use rtdb_format::event::StoredEvent;
use rtdb_storage_encoding::coord::Version;
use rtdb_storage_encoding::time::{EventHeader, EventOp};
use rtdb_value::time::Interval;
use rtdb_value::timestamp::Timestamp;

mod believed;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod gather;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod receipt;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod scan;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod selection;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod start;

pub use receipt::ReceiptVersion;
pub(super) use receipt::selected_receipt;
pub(super) use believed::{Aside, BelievedHistory, Window, believed, changed_since, is_whole};
pub(super) use gather::page_may_add;
use scan::Scan;

/// Whether a page whose newest version has the system time `newest` may hold a version no older than `stop`, the version at
/// which the read of a row stops.
pub fn page_reaches(stop: Option<EventHeader>, newest: Option<Timestamp>) -> bool {
    gather::page_may_add(stop.map(|stop| stop.system_from.0), newest.map(|newest| newest.0))
}

/// Whether a file whose last position is `last` may hold a version no older than `stop`.
pub fn file_reaches(stop: Option<EventHeader>, last: Option<Version>) -> bool {
    gather::file_may_add(stop.and_then(believed::position), last.map(|last| last.0))
}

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
    /// The valid time the read asks for. The stop rule is the one every row read shares
    /// ([`rtdb_changes::changes::HistoryWindow`]).
    window: rtdb_changes::changes::HistoryWindow,
    /// The traversal and whether the held events settle the read's window.
    scan: Scan,
}

impl<E> Default for VisibleHistory<E> {
    fn default() -> Self { Self::within(rtdb_changes::changes::HistoryWindow::always()) }
}

impl<E> VisibleHistory<E> {
    /// The history a read over `window` needs.
    pub(super) fn within(window: rtdb_changes::changes::HistoryWindow) -> Self {
        Self { events: Vec::new(), window, scan: Scan::Prefix }
    }
}

impl<E: HistoryEvent> VisibleHistory<E> {
    /// Once the history covers every valid instant, only versions at or above this system time can affect it.
    pub(super) fn settled_system_from(&self) -> Option<Timestamp> {
        self.events.last().filter(|_| self.scan.settled()).map(|event| event.header().system_from)
    }

    /// Whether this history asks for a narrow valid-time window rather than all of valid time.
    pub(super) fn is_narrow(&self) -> bool {
        let (from, to) = self.window.bounds();
        scan::narrow(from, to)
    }

    /// Whether a single newest admitted header settles this window by itself: once offered,
    /// `VisibleHistory` is settled and wants no older version.
    pub(super) fn single_header_settles(&self, header: &EventHeader) -> bool {
        let (from, to) = self.window.bounds();
        from < to
            && (header.op == EventOp::Erase
                || (header.valid_time.lower().0 <= from && to <= header.valid_time.upper().0))
    }

    /// The positions, in `headers` (newest first, every one admitted at the cut), of the versions a read over this
    /// history's window keeps when they alone settle it: the window's closure (`RTDB.Read.VisibleWindow.closure_sound`).
    /// `None` when they do not settle it, or the window is all of valid time: the read then takes the newest-first prefix.
    pub(super) fn live_closure(&self, headers: &[EventHeader]) -> Option<std::collections::BTreeSet<usize>> {
        let (from, to) = self.window.bounds();
        if !scan::narrow(from, to) { return None; }
        let edits = headers.iter().map(|header| (valid_time(header.valid_time), header.op == EventOp::Erase));
        if !rtdb_changes::changes::HistoryWindow::settles(self.window.clone(), edits) { return None; }
        Some(rtdb_changes::changes::window_closure(&by_valid(headers), from, to))
    }

    /// After the live segments: a history the live versions leave unsettled over a window narrower than all of valid
    /// time reads its persisted versions by valid time, through the window's closure.
    pub(super) fn enter_closure(&mut self) {
        let (from, to) = self.window.bounds();
        self.scan = self.scan.persisted(from, to);
    }

    pub(super) fn in_closure(&self) -> bool { self.scan.in_closure() }

    pub(super) fn window_bounds(&self) -> (i64, i64) { self.window.bounds() }

    /// The versions held so far, newest first, leaving none.
    pub(super) fn take_events(&mut self) -> Vec<E> { std::mem::take(&mut self.events) }

    /// Ends a closure read with the versions it keeps, newest first.
    pub(super) fn finish_closure(&mut self, events: Vec<E>) {
        self.events = events;
        self.scan = self.scan.with_settlement(true);
    }

    /// Whether a version with `header` could still be seen at the cut: any version while the history is unsettled, and
    /// after, only one newer than the version that settled it. A closure read takes no version offered by recency.
    pub(super) fn wants(&self, header: &EventHeader) -> bool {
        if self.scan.in_closure() { return false; }
        gather::wanted(self.scan.settled(), self.events.last().map(offer_of), offered(*header))
    }

    /// Places `event`, which [`Self::wants`], among the held versions, and drops every version it leaves superseded: those
    /// after the first that settles the key for the read's window, an erase or the version whose valid time, with the
    /// newer versions', covers the window.
    pub(super) fn insert(&mut self, event: E) {
        let (from, to) = self.window.bounds();
        let settled = gather::gather(&mut self.events, event, from, to, offer_of);
        self.scan = self.scan.with_settlement(settled);
    }

    pub(super) fn into_events(self) -> Vec<E> {
        self.events
    }
}

/// The versions of `events`, one key's admitted versions, that a read over `window` at the cut sees, newest first.
pub(super) fn seen(events: Vec<StoredEvent>, window: rtdb_changes::changes::HistoryWindow) -> Vec<StoredEvent> {
    let mut history = VisibleHistory::within(window);
    for event in events {
        if history.wants(&event.header()) { history.insert(event); }
    }
    history.into_events()
}

fn offer_of<E: HistoryEvent>(event: &E) -> gather::Offer { offered(event.header()) }

/// A version as [`gather`] orders it.
fn offered(header: EventHeader) -> gather::Offer {
    let (system, order) = header.precedence();
    gather::Offer {
        order: (system.0, order), lo: header.valid_time.lower().0, hi: header.valid_time.upper().0,
        erases: header.op == EventOp::Erase,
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
#[allow(clippy::indexing_slicing, reason = "`by_valid` numbers the given headers, and an edge names one of its numbers.")]
pub(super) fn open_start(headers: &[EventHeader], from: i64, to: i64) -> Option<(i64, EventHeader)> {
    let index = by_valid(headers);
    let edge = rtdb_changes::changes::window_edges(&index, from, to).find(|edge| edge.side == rtdb_changes::changes::EdgeSide::Before)?;
    let shown = headers[edge.position];
    if !start::start_probe(shown.op == EventOp::Put, edge.from, edge.to) { return None; }
    let ended = edge.bound(&index).map(|position| edge.reach(index.span(position)));
    start::undecided(edge.from, edge.to, ended).map(|start| (start, shown))
}

/// The valid times of headers, newest first. An erase defines every instant.
pub(super) fn by_valid(headers: &[EventHeader]) -> rtdb_changes::changes::ScannedVersions {
    headers.iter().map(|header| {
        if header.op == EventOp::Erase { rtdb_schema::model::ValidTime::ALWAYS } else { valid_time(header.valid_time) }
    }).collect()
}

/// A stored interval as the typed model spells it.
fn valid_time(valid: Interval) -> rtdb_schema::model::ValidTime {
    rtdb_schema::model::ValidTime::stored(valid.lower().0, valid.upper().0)
}

#[cfg(test)]
mod tests {
    use std::borrow::Cow;
    use rtdb_format::event::StoredOperation;
    use rtdb_storage_encoding::{id::Iid, position::TxId, time::EventPosition};

    use super::*;

    fn event(system_from: i64, valid: (i64, i64), operation: StoredOperation) -> StoredEvent {
        StoredEvent {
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
    fn only_a_crossing_put_has_an_undecided_start_after_the_last_newer_end() {
        let shown = put(1, (0, 20)).header();
        let earlier = put(2, (2, 6)).header();
        let later = event(3, (5, 8), StoredOperation::DELETE).header();
        assert_eq!(open_start(&[shown], 10, 12), Some((0, shown)));
        assert_eq!(open_start(&[later, earlier, shown], 10, 12), Some((8, shown)));
        assert_eq!(open_start(&[later, earlier, shown], 8, 12), None);
        assert_eq!(open_start(&[later, earlier, shown], 7, 12), None);
        assert_eq!(open_start(&[shown], 0, 12), None);
    }

    #[test]
    fn only_live_coverage_of_a_narrow_window_supplies_a_closure() {
        let row = put(1, (0, 20)).header();
        let partial = put(2, (2, 6)).header();
        let all = VisibleHistory::<StoredEvent>::default();
        assert!(all.live_closure(&[put(3, ALWAYS).header()]).is_none());
        let history = VisibleHistory::<StoredEvent>::within(rtdb_changes::changes::HistoryWindow::between(0, 20));
        assert!(history.live_closure(&[partial]).is_none());
        assert_eq!(history.live_closure(&[partial, row]), Some(std::collections::BTreeSet::from([0, 1])));
    }

    #[test]
    fn single_header_settles_matches_seen_singleton() {
        let covering = put(5, (0, 20));
        let always = put(5, ALWAYS);
        let erase = event(5, (0, 1), StoredOperation::Erase);
        let partial = put(4, (2, 6));
        let older = put(1, ALWAYS);

        let all = VisibleHistory::<StoredEvent>::default();
        assert!(!all.single_header_settles(&covering.header()));
        assert!(all.single_header_settles(&always.header()));
        assert!(all.single_header_settles(&erase.header()));
        for newest in [always.clone(), erase.clone()] {
            let mut h = VisibleHistory::<StoredEvent>::default();
            h.insert(newest.clone());
            assert!(h.settled_system_from().is_some());
            assert!(!h.wants(&partial.header()));
            assert!(!h.wants(&older.header()));
        }

        let window = rtdb_changes::changes::HistoryWindow::between(0, 20);
        let narrow = VisibleHistory::<StoredEvent>::within(window.clone());
        for newest in [covering, always, erase] {
            assert!(narrow.single_header_settles(&newest.header()));
            assert_eq!(
                seen(vec![newest.clone(), partial.clone(), older.clone()], window.clone()),
                vec![newest],
            );
        }
        assert!(!narrow.single_header_settles(&partial.header()));
    }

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
