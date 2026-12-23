//! The versions of a row that a write of it depends on: those a read at the cut sees from the least valid time of the write on.
//!
//! They are the newest versions down to those that settle that time, or down to its newest erase. A write derives its
//! entries and its bounds from what stands, so an older version changes nothing (`RTDB.Read.BelievedRead`). Each source is
//! judged by its headers first, so only a version that is kept is decoded.

use rtdb_format::event::StoredEvent;
use rtdb_value::{time::EventHeader, timestamp::Timestamp};

use super::{gather, offered};

/// How many of the versions, newest first, stand at the cut from `from` on, and whether they settle that time.
fn standing(headers: &[EventHeader], from: Timestamp) -> (usize, bool) {
    match gather::settles(headers, from.0, i64::MAX, |header| offered(*header)) {
        Some(count) => (count, true),
        None => (headers.len(), false),
    }
}

/// The versions of `events`, a whole history newest first, that stand at its cut from `from` on.
pub(in crate::persisted) fn believed(events: &[StoredEvent], from: Timestamp) -> &[StoredEvent] {
    let headers: Vec<EventHeader> = events.iter().map(StoredEvent::header).collect();
    events.split_at(standing(&headers, from).0).0
}

/// Whether `events`, the versions of a row that stand from `from` on, are its whole history: they do not settle that time.
pub(in crate::persisted) fn is_whole(events: &[StoredEvent], from: Timestamp) -> bool {
    let headers: Vec<EventHeader> = events.iter().map(StoredEvent::header).collect();
    !standing(&headers, from).1
}

/// One row's versions as its sources give them.
#[derive(Debug)]
pub(in crate::persisted) struct BelievedHistory {
    /// The least valid time that the read asks for.
    from: Timestamp,
    /// Newest first.
    events: Vec<StoredEvent>,
    settled: bool,
    /// The newest version that an erase of the row took away. Every older one went with it.
    erased: Option<EventHeader>,
}

impl BelievedHistory {
    pub(in crate::persisted) fn over(from: Timestamp) -> Self { Self { from, events: Vec::new(), settled: false, erased: None } }

    /// The version below which none stands: the oldest one held, once those held settle the row, or the newest erased one.
    fn settling(&self) -> Option<EventHeader> {
        self.events.last().filter(|_| self.settled).map(StoredEvent::header).or(self.erased)
    }

    /// Whether a page whose newest version has the system time `newest` may hold a version that stands.
    pub(in crate::persisted) fn takes_page(&self, newest: Option<Timestamp>) -> bool {
        gather::page_may_add(self.settling().map(|header| header.system_from.0), newest.map(|newest| newest.0))
    }

    /// The position of the version that settles the row, where it records one.
    pub(in crate::persisted) fn settled_at(&self) -> Option<u64> {
        self.settling().and_then(|header| header.position).and_then(|position| u64::try_from(position.transaction.0).ok())
    }

    /// Whether a file whose last position is `last` may hold a version that stands.
    pub(in crate::persisted) fn takes_file(&self, last: Option<u64>) -> bool { gather::file_may_add(self.settled_at(), last) }

    /// How many of `source`, the versions of one source newest first, stand beside those held.
    pub(in crate::persisted) fn wanted(&self, source: &[EventHeader]) -> usize {
        let mut all: Vec<(EventHeader, bool)> = self.events.iter().map(|event| (event.header(), false))
            .chain(source.iter().filter(|header| self.erased.is_none_or(|erased| header.precedence() > erased.precedence()))
                .map(|header| (*header, true)))
            .collect();
        all.sort_by_key(|(header, _)| std::cmp::Reverse(header.precedence()));
        let headers: Vec<EventHeader> = all.iter().map(|(header, _)| *header).collect();
        all.iter().take(standing(&headers, self.from).0).filter(|(_, new)| *new).count()
    }

    /// Adds versions that [`Self::wanted`] chose, as the masks leave them, and drops those that no longer stand.
    pub(in crate::persisted) fn take(&mut self, read: Vec<StoredEvent>) {
        self.events.extend(read);
        self.events.sort_by_key(|event| std::cmp::Reverse(event.header().precedence()));
        let headers: Vec<EventHeader> = self.events.iter().map(StoredEvent::header).collect();
        let (count, settled) = standing(&headers, self.from);
        self.events.truncate(count);
        self.settled = settled;
    }

    /// Notes that an erase of the row took the version at `header` away.
    pub(in crate::persisted) fn erase(&mut self, header: EventHeader) {
        if self.erased.is_none_or(|erased| header.precedence() > erased.precedence()) { self.erased = Some(header); }
    }

    pub(in crate::persisted) fn into_events(self) -> Vec<StoredEvent> { self.events }
}

#[cfg(test)]
mod tests {
    use rtdb_format::event::StoredOperation;
    use rtdb_value::{id::Iid, position::TxId, time::{EventPosition, Interval}};

    use super::*;

    const ALWAYS: (i64, i64) = (i64::MIN, i64::MAX);

    fn version(at: i64, valid: (i64, i64), operation: StoredOperation) -> StoredEvent {
        StoredEvent {
            admission: None, origin: None, entity_key: None, iid: Iid::MIN, commit_position: 0, recency: None,
            position: Some(EventPosition { transaction: TxId(at), ordinal: 0 }), system_from: Timestamp(at),
            valid_time: Interval::from_micros(valid.0, valid.1).unwrap(), operation,
        }
    }

    fn put(at: i64, valid: (i64, i64)) -> StoredEvent { version(at, valid, StoredOperation::Put(Default::default())) }

    /// Reads the sources in turn as a read of the store does.
    fn gathered(sources: &[Vec<StoredEvent>]) -> BelievedHistory { gathered_from(Timestamp::MIN, sources) }

    fn gathered_from(from: Timestamp, sources: &[Vec<StoredEvent>]) -> BelievedHistory {
        let mut held = BelievedHistory::over(from);
        for source in sources {
            let headers: Vec<EventHeader> = source.iter().map(StoredEvent::header).collect();
            let wanted = held.wanted(&headers);
            held.take(source.iter().take(wanted).cloned().collect());
        }
        held
    }

    #[test]
    fn a_masked_newest_version_ends_the_walk() {
        let masked = version(30, ALWAYS, StoredOperation::Redacted);
        let held = gathered(&[vec![masked.clone()], vec![put(20, ALWAYS), put(10, ALWAYS)]]);
        assert!(!held.takes_file(Some(20)));
        assert_eq!(held.into_events(), [masked]);
    }

    #[test]
    fn a_version_that_an_erase_of_the_row_took_ends_the_walk() {
        let mut held = gathered(&[vec![put(40, (0, 5))]]);
        assert!(held.takes_file(Some(10)));
        held.erase(put(30, ALWAYS).header());
        assert!(!held.takes_file(Some(29)) && !held.takes_page(Some(Timestamp(29))));
        assert!(held.takes_file(Some(35)), "a file with a newer version is read");
        assert_eq!(held.wanted(&[put(35, (5, 9)).header(), put(30, ALWAYS).header(), put(20, (9, 12)).header()]), 1);
        held.erase(put(10, ALWAYS).header());
        assert!(!held.takes_file(Some(29)), "an older erased version opens nothing again");
        assert_eq!(held.into_events(), [put(40, (0, 5))]);
    }

    #[test]
    fn a_file_is_left_only_where_its_last_position_is_known_and_older() {
        let held = gathered(&[vec![put(30, ALWAYS)]]);
        assert!(!held.takes_file(Some(29)));
        assert!(held.takes_file(Some(30)), "one commit may write a row twice");
        assert!(held.takes_file(None), "a file without a position is read");
        let unplaced = gathered(&[vec![StoredEvent { position: None, ..put(30, ALWAYS) }]]);
        assert!(unplaced.takes_file(Some(1)), "a version without a position rules no file out");
        assert!(gathered(&[vec![put(30, (0, 5))]]).takes_file(Some(1)), "an open row takes every file");
    }

    #[test]
    fn sources_in_any_order_leave_the_versions_that_the_whole_history_shows() {
        let mut seed = 0x9E37_79B9_7F4A_7C15_u64;
        let mut next = |below: u64| {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            (seed >> 33) % below
        };
        for _ in 0..500 {
            let count = 1 + next(12) as i64;
            let mut whole: Vec<StoredEvent> = (1..=count).rev().map(|at| {
                let from = next(20) as i64;
                let valid = if next(3) == 0 { ALWAYS } else { (from, from + 1 + next(10) as i64) };
                version(at, valid, match next(8) {
                    0 => StoredOperation::DELETE,
                    1 => StoredOperation::Erase,
                    2 => StoredOperation::Redacted,
                    _ => StoredOperation::Put(Default::default()),
                })
            }).collect();
            whole.sort_by_key(|event| std::cmp::Reverse(event.header().precedence()));
            let mut sources = vec![Vec::new(); 3];
            for event in &whole { sources[next(3) as usize].push(event.clone()); }
            for from in [Timestamp::MIN, Timestamp(next(32) as i64)] {
                let expected = believed(&whole, from).to_vec();
                assert_eq!(gathered_from(from, &sources).into_events(), expected);
                sources.reverse();
                assert_eq!(gathered_from(from, &sources).into_events(), expected);
                for at in from.0.max(0)..32 {
                    let shown = |events: &[StoredEvent]| super::super::selected_event(events, Timestamp(at), None).cloned();
                    assert_eq!(shown(&expected), shown(&whole), "at {at} of the read from {from:?}");
                }
            }
        }
    }
}
