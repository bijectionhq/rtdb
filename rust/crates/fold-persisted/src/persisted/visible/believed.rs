//! The versions of a row that a write of it depends on: those a read at the cut sees from the least valid time of the write on.
//!
//! They are the newest versions down to those that settle that time, or down to its newest erase. A write derives its
//! entries and its bounds from what stands, so an older version changes nothing (`RTDB.Read.BelievedRead`). Each source is
//! judged by its headers first, so only a version that is kept is decoded.
//!
//! A read since a basis keeps every version written after the basis too, and goes on until the versions at or below the
//! basis settle that time. So it holds each change since the basis, and what stood there.
//!
//! A page of a feed is a read since the position before its first commit that leaves out what was written after its last. It
//! goes on to the newest put it may hold, because a delete does not name the row.

use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_storage_encoding::time::{EventHeader, EventOp};
use rtdb_value::timestamp::Timestamp;

use super::{gather, offered, start};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod believed_step;

use believed_step as step;

/// What a read of one row asks for.
#[derive(Clone, Copy, Debug)]
pub(in crate::persisted) struct Window {
    /// The least valid time.
    from: Timestamp,
    /// The position of the basis. Only the versions at or below it settle the row.
    since: Option<u64>,
    /// The last position that a page of a feed tells of.
    through: Option<u64>,
    /// The versions come as they are stored, without the masks of an erase.
    raw: bool,
    /// The versions go down to a put, which names the row.
    named: bool,
}

impl Window {
    /// The versions that stand at the cut from `from` on.
    pub(in crate::persisted) fn standing(from: Timestamp) -> Self { Self { from, since: None, through: None, raw: false, named: false } }

    /// Every version after the position `basis`, and those that stood there. The basis has a position and no system time,
    /// since the commits on both sides of it may share one. A caller that compares two cuts judges by itself what an erase left
    /// of a version at each of them, so the versions come raw.
    pub(in crate::persisted) fn since(basis: u64) -> Self {
        Self { from: Timestamp::MIN, since: Some(basis), through: None, raw: true, named: false }
    }

    /// The versions of the commits in `(since, through]`, each later erase of the row, the versions that stood at `since`, and the
    /// newest put at or below `through`.
    pub(in crate::persisted) fn told(since: u64, through: u64) -> Self {
        Self { from: Timestamp::MIN, since: Some(since), through: Some(through), raw: false, named: true }
    }

    /// A version for the count of those that settle the row: one that may be newer than the basis defines no instant.
    fn judged(self, header: EventHeader) -> gather::Offer {
        let offer = offered(header);
        let stood = gather::stood_at(self.since, position(header));
        let (lo, hi, erases) = start::defined(stood, offer.lo, offer.hi, offer.erases);
        gather::Offer { lo, hi, erases, ..offer }
    }
}

pub(super) fn position(header: EventHeader) -> Option<u64> {
    step::commit_position(header.position.map(|position| position.transaction.0))
}

/// Where a version lies in the order of its row, as [`step::above_erased`] compares it.
fn order(header: EventHeader) -> (i64, (u128, u64)) {
    let (at, place) = header.precedence();
    (at.0, place)
}

/// How many of the versions, newest first, `window` asks for, and whether they settle it.
fn standing(headers: &[EventHeader], window: Window) -> (usize, bool) {
    let settled = gather::settles(headers, window.from.0, i64::MAX, |header| window.judged(*header));
    let settled = match step::needs_name(settled, window.named) {
        Some(count) => gather::down_to_a_name(count, headers.iter().position(|header| header.op == EventOp::Put)),
        None => settled,
    };
    step::kept_count(settled, headers.len())
}

/// The versions of `events`, a whole history newest first, that stand at its cut from `from` on.
pub(in crate::persisted) fn believed(events: &[StoredEvent], from: Timestamp) -> &[StoredEvent] {
    asked_of(events, Window::standing(from))
}

/// The versions of `events`, a whole history newest first or a read since an earlier basis, that a read since `basis` holds.
pub(in crate::persisted) fn changed_since(events: &[StoredEvent], basis: u64) -> &[StoredEvent] {
    asked_of(events, Window::since(basis))
}

fn asked_of(events: &[StoredEvent], window: Window) -> &[StoredEvent] {
    let headers: Vec<EventHeader> = events.iter().map(StoredEvent::header).collect();
    events.split_at(standing(&headers, window).0).0
}

/// Whether `events`, the versions of a row that stand from `from` on, are its whole history: they do not settle that time.
pub(in crate::persisted) fn is_whole(events: &[StoredEvent], from: Timestamp) -> bool {
    let headers: Vec<EventHeader> = events.iter().map(StoredEvent::header).collect();
    !standing(&headers, Window::standing(from)).1
}

/// The columns of the cells that were left out of puts, because no reader decodes them, each with its version.
pub(in crate::persisted) type Aside = Vec<(EventHeader, Vec<String>)>;

/// One row's versions as its sources give them.
#[derive(Debug)]
pub(in crate::persisted) struct BelievedHistory {
    window: Window,
    /// Newest first.
    events: Vec<StoredEvent>,
    settled: bool,
    /// The newest version that an erase of the row took away. Every older one went with it.
    erased: Option<EventHeader>,
    /// A put was left out because it is newer than the page.
    newer_put: bool,
    /// A source held older versions than those read of it.
    left_older: bool,
    unread: Aside,
}

impl BelievedHistory {
    pub(in crate::persisted) fn over(window: Window) -> Self {
        Self { window, events: Vec::new(), settled: false, erased: None, newer_put: false, left_older: false, unread: Vec::new() }
    }

    /// Whether the versions come as they are stored.
    pub(in crate::persisted) fn is_raw(&self) -> bool { self.window.raw }

    /// Whether the page leaves the version at `header` out, by its header alone.
    pub(in crate::persisted) fn leaves_out(&mut self, header: EventHeader) -> bool {
        let left = gather::after_the_page(self.window.through, position(header), header.op == EventOp::Erase);
        self.newer_put = step::newer_put(self.newer_put, left, header.op == EventOp::Put);
        left
    }

    /// Whether the read goes on below the version at `header`, which an erase of the row took away. A page tells of each erase
    /// in its window, so it goes on until the versions from before the window.
    pub(in crate::persisted) fn passes_erased(&self, header: EventHeader) -> bool {
        !gather::stood_at(self.window.since, position(header))
    }

    /// Notes that a source has older versions than those read of it. If a mask took the put that ended the read, one of them
    /// may name the row. An erase of the row took them all.
    pub(in crate::persisted) fn leave_older(&mut self) { self.left_older = step::left_older(self.left_older, self.erased.is_some()); }

    /// Whether nothing held names the row while the row has, or may have, one that this read left out.
    pub(in crate::persisted) fn lacks_name(&self) -> bool {
        let named = self.events.iter().any(|event| match event.operation {
            StoredOperation::Put(_) => true,
            StoredOperation::Redacted => event.entity_key.is_some(),
            StoredOperation::Delete(_) | StoredOperation::Erase => false,
        });
        step::nameless(self.left_older, self.newer_put, named)
    }

    /// Whether an erase of the row is among the versions held.
    pub(in crate::persisted) fn holds_erase(&self) -> bool {
        self.events.iter().any(|event| matches!(event.operation, StoredOperation::Erase))
    }

    /// The version below which none stands: the oldest one held, once those held settle the row, or the newest erased one.
    fn settling(&self) -> Option<EventHeader> {
        match self.events.last() {
            Some(oldest) if step::oldest_settles(self.settled, self.events.len()) => Some(oldest.header()),
            _ => self.erased,
        }
    }

    /// Whether a page whose newest version has the system time `newest` may hold a version that stands.
    pub(in crate::persisted) fn takes_page(&self, newest: Option<Timestamp>) -> bool {
        gather::page_may_add(self.settling().map(|header| header.system_from.0), newest.map(|newest| newest.0))
    }

    /// The position of the version that settles the row, where it records one.
    pub(in crate::persisted) fn settled_at(&self) -> Option<u64> {
        self.settling().and_then(position)
    }

    /// Whether a file whose last position is `last` may hold a version that stands.
    pub(in crate::persisted) fn takes_file(&self, last: Option<u64>) -> bool { gather::file_may_add(self.settled_at(), last) }

    /// How many of `source`, the versions of one source newest first, stand beside those held.
    pub(in crate::persisted) fn wanted(&self, source: &[EventHeader]) -> usize {
        if source.is_empty() {
            return 0;
        }
        if self.events.is_empty() && self.erased.is_none()
            && (source.len() == 1 || source.windows(2).all(|w| w[0].precedence() >= w[1].precedence()))
        {
            return standing(source, self.window).0;
        }
        let erased = self.erased.map(order);
        let mut all: Vec<(EventHeader, bool)> = self.events.iter().map(|event| (event.header(), false))
            .chain(source.iter().filter(|header| step::above_erased(order(**header), erased)).map(|header| (*header, true)))
            .collect();
        all.sort_by_key(|(header, _)| std::cmp::Reverse(header.precedence()));
        let headers: Vec<EventHeader> = all.iter().map(|(header, _)| *header).collect();
        let new: Vec<bool> = all.iter().map(|(_, new)| *new).collect();
        step::count_new(&new, standing(&headers, self.window).0)
    }

    /// Adds versions that [`Self::wanted`] chose, as the masks leave them, and drops those that no longer stand.
    pub(in crate::persisted) fn take(&mut self, read: Vec<StoredEvent>) {
        if self.events.is_empty() {
            self.events = read;
        } else {
            self.events.extend(read);
        }
        if self.events.len() == 1 {
            let header = self.events[0].header();
            let (count, settled) = standing(std::slice::from_ref(&header), self.window);
            self.events.truncate(count);
            self.settled = settled;
            return;
        }
        self.events.sort_by_key(|event| std::cmp::Reverse(event.header().precedence()));
        let headers: Vec<EventHeader> = self.events.iter().map(StoredEvent::header).collect();
        let (count, settled) = standing(&headers, self.window);
        self.events.truncate(count);
        self.settled = settled;
    }

    /// Notes that an erase of the row took the version at `header` away.
    pub(in crate::persisted) fn erase(&mut self, header: EventHeader) {
        if step::above_erased(order(header), self.erased.map(order)) { self.erased = Some(header); }
    }

    /// Notes the columns of the cells that were left out of a put.
    pub(in crate::persisted) fn leave_unread(&mut self, header: EventHeader, columns: Vec<String>) {
        if !columns.is_empty() { self.unread.push((header, columns)); }
    }

    pub(in crate::persisted) fn into_events(self) -> Vec<StoredEvent> { self.events }

    /// The versions, and the cells that they lack. Some may be of a version that no longer stands.
    pub(in crate::persisted) fn into_parts(self) -> (Vec<StoredEvent>, Aside) { (self.events, self.unread) }
}

#[cfg(test)]
mod tests {
    use rtdb_format::event::StoredOperation;
    use rtdb_storage_encoding::{id::Iid, position::TxId, time::EventPosition};
    use rtdb_value::time::Interval;

    use super::*;

    const ALWAYS: (i64, i64) = (i64::MIN, i64::MAX);

    fn version(at: i64, valid: (i64, i64), operation: StoredOperation) -> StoredEvent {
        StoredEvent {
            origin: None, entity_key: None, iid: Iid::MIN, commit_position: 0, recency: None,
            position: Some(EventPosition { transaction: TxId(at), ordinal: 0 }), system_from: Timestamp(at),
            valid_time: Interval::from_micros(valid.0, valid.1).unwrap(), operation,
        }
    }

    fn put(at: i64, valid: (i64, i64)) -> StoredEvent { version(at, valid, StoredOperation::Put(Default::default())) }

    /// Reads the sources in turn as a read of the store does.
    fn gathered(sources: &[Vec<StoredEvent>]) -> BelievedHistory { gathered_from(Timestamp::MIN, sources) }

    fn gathered_from(from: Timestamp, sources: &[Vec<StoredEvent>]) -> BelievedHistory { gathered_over(Window::standing(from), sources) }

    fn gathered_over(window: Window, sources: &[Vec<StoredEvent>]) -> BelievedHistory {
        let mut held = BelievedHistory::over(window);
        for source in sources {
            let source: Vec<StoredEvent> = source.iter().filter(|event| !held.leaves_out(event.header())).cloned().collect();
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
    fn at_one_system_time_the_position_tells_what_stood_at_the_basis() {
        let at_ten = |position: i64| StoredEvent { system_from: Timestamp(10), ..put(position, ALWAYS) };
        let whole = [at_ten(5), at_ten(4), at_ten(3)];
        for (basis, held) in [(5, 1), (4, 2), (3, 3), (2, 3)] {
            assert_eq!(changed_since(&whole, basis), &whole[..held], "since {basis}");
            assert_eq!(gathered_over(Window::since(basis), &[whole.to_vec()]).into_events(), &whole[..held]);
        }
    }

    #[test]
    fn a_page_leaves_later_versions_out_and_holds_a_later_erase() {
        let whole = [version(9, ALWAYS, StoredOperation::Erase), put(8, ALWAYS), put(7, ALWAYS), put(6, ALWAYS), put(5, ALWAYS), put(4, ALWAYS)];
        let held = gathered_over(Window::told(5, 7), &[whole.to_vec()]);
        assert!(held.holds_erase() && !held.lacks_name());
        assert_eq!(held.into_events(), [&whole[..1], &whole[2..5]].concat());
        let held = gathered_over(Window::told(5, 7), &[whole[3..].to_vec(), whole[..3].to_vec()]);
        assert_eq!(held.into_events(), [&whole[..1], &whole[2..5]].concat(), "in any order of the files");
    }

    #[test]
    fn a_page_without_a_put_says_whether_the_row_has_one() {
        let delete = |at| version(at, ALWAYS, StoredOperation::DELETE);
        let held = gathered_over(Window::told(4, 5), &[vec![delete(5), delete(4), delete(3)], vec![put(2, ALWAYS), put(1, ALWAYS)]]);
        assert!(!held.lacks_name() && !held.takes_file(Some(1)));
        assert_eq!(held.into_events(), [delete(5), delete(4), delete(3), put(2, ALWAYS)]);
        assert!(gathered_over(Window::told(4, 5), &[vec![put(6, ALWAYS), delete(5)]]).lacks_name());
        assert!(!gathered_over(Window::told(4, 5), &[vec![delete(6), delete(5)]]).lacks_name(), "the whole history was read");
    }

    #[test]
    fn a_page_goes_on_below_an_erased_version_until_the_versions_from_before_it() {
        let held = BelievedHistory::over(Window::told(4, 9));
        assert!(held.passes_erased(put(5, ALWAYS).header()));
        assert!(!held.passes_erased(put(4, ALWAYS).header()));
        assert!(!BelievedHistory::over(Window::standing(Timestamp::MIN)).passes_erased(put(5, ALWAYS).header()));
    }

    #[test]
    fn a_version_without_a_position_is_kept_as_a_change_and_settles_nothing() {
        let unplaced = StoredEvent { position: None, ..put(30, ALWAYS) };
        let whole = [unplaced, put(20, ALWAYS), put(10, ALWAYS)];
        assert_eq!(changed_since(&whole, 25), &whole[..2]);
    }

    #[test]
    fn a_read_since_a_basis_opens_no_file_below_what_stood_there() {
        let held = gathered_over(Window::since(30), &[vec![put(40, ALWAYS), put(30, ALWAYS)]]);
        assert!(!held.takes_file(Some(29)) && !held.takes_page(Some(Timestamp(29))));
        let open = gathered_over(Window::since(35), &[vec![put(40, ALWAYS)]]);
        assert!(open.takes_file(Some(29)), "the version that stood at the basis is not read yet");
    }

    #[test]
    fn a_read_since_any_basis_holds_each_change_after_it_and_shows_what_stood_there() {
        let mut seed = 0xD1B5_4A32_D192_ED03_u64;
        let mut next = |below: u64| {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            (seed >> 33) % below
        };
        for _ in 0..300 {
            let count = 1 + next(12) as i64;
            let mut whole: Vec<StoredEvent> = (1..=count).map(|at| {
                let from = next(20) as i64;
                let valid = if next(3) == 0 { ALWAYS } else { (from, from + 1 + next(10) as i64) };
                let operation = match next(8) {
                    0 => StoredOperation::DELETE,
                    1 => StoredOperation::Erase,
                    2 => StoredOperation::Redacted,
                    _ => StoredOperation::Put(Default::default()),
                };
                // Two commits share each system time.
                StoredEvent { system_from: Timestamp(at / 2), ..version(at, valid, operation) }
            }).collect();
            whole.sort_by_key(|event| std::cmp::Reverse(event.header().precedence()));
            let mut sources = vec![Vec::new(); 3];
            for event in &whole { sources[next(3) as usize].push(event.clone()); }
            for basis in 0..=count as u64 + 1 {
                let read = gathered_over(Window::since(basis), &sources).into_events();
                assert_eq!(read, changed_since(&whole, basis));
                sources.reverse();
                assert_eq!(gathered_over(Window::since(basis), &sources).into_events(), read);
                assert_eq!(changed_since(changed_since(&whole, basis), basis + 1), changed_since(&whole, basis + 1));
                let parted = |events: &[StoredEvent]| -> (Vec<StoredEvent>, Vec<StoredEvent>) {
                    events.iter().cloned().partition(|event| position(event.header()).is_none_or(|at| at > basis))
                };
                let ((changes, stood), (every_change, whole_basis)) = (parted(&read), parted(&whole));
                assert_eq!(changes, every_change, "since {basis}");
                for at in 0..32 {
                    let shown = |events: &[StoredEvent]| super::super::selected_event(events, Timestamp(at), None).cloned();
                    assert_eq!(shown(&stood), shown(&whole_basis), "at {at} of the basis {basis}");
                }
            }
        }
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
