//! Pure decisions of the typed pages: where a change page ends, what it tells, and what a read page says of itself.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// The earlier end of two parts of one page.
pub(crate) open spec fn earlier(held: Option<u64>, end: u64) -> u64 {
    match held {
        Some(at) => if at < end { at } else { end },
        None => end,
    }
}
}

/// The completed wire page may fill the last byte of the transport envelope.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (encoded <= ceiling),
))]
// lean-link: wire_evidence = RTDB.Read.WireEvidence.frameFits
fn read_page_fits(encoded: u128, ceiling: u128) -> bool {
    encoded <= ceiling
}

/// Keep the page intact or report the exact limit, without narrowing its measured size.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if bytes as int <= limit as int { Ok(page) } else { Err(limit) },
))]
pub(super) fn bounded_read<P>(page: P, bytes: usize, limit: u64) -> Result<P, u64> {
    if read_page_fits(bytes as u128, limit as u128) { Ok(page) } else { Err(limit) }
}

/// The end of a page that also reads a table whose definition holds through `end`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == earlier(held, end),
))]
pub(super) fn page_end(held: Option<u64>, end: u64) -> u64 {
    match held {
        Some(at) => if at < end { at } else { end },
        None => end,
    }
}

/// Whether a requested cut lies past what every scan has seen.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (requested matches Some(cut) && cut > seen),
))]
pub(super) fn past_seen(requested: Option<u64>, seen: u64) -> bool {
    match requested {
        Some(cut) => cut > seen,
        None => false,
    }
}

/// Whether an interest in the latest rows is refused. It needs event pages, and a table without valid time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(event_pages && !valid_time),
))]
pub(super) fn refuses_latest(event_pages: bool, valid_time: bool) -> bool {
    !event_pages || valid_time
}

/// Whether a touch can be told to a reader: it is not withheld, and the reader sees it or an image that it ended.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!withheld && (visible || images)),
))]
pub(super) fn tellable(withheld: bool, visible: bool, images: bool) -> bool {
    !withheld && (visible || images)
}

/// Whether a restore that one scan passed stands before the one held, which every scan passed so far.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (held matches Some(first) ==> at < first),
))]
pub(super) fn earlier_restore(held: Option<u64>, at: u64) -> bool {
    match held {
        Some(first) => at < first,
        None => true,
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct RestoreMarker {
    pub(super) cap: u64,
    pub(super) at: u64,
    pub(super) cap_time_micros: Option<i64>,
}

/// Live and expired feeds carry the cap's time, never the restore commit's time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.cap == cap, out.at == at, out.cap_time_micros == cap_time,
))]
pub(super) fn restore_marker(cap: u64, at: u64, cap_time: Option<i64>) -> RestoreMarker {
    RestoreMarker { cap, at, cap_time_micros: cap_time }
}

/// Keep the entire earliest marker, including the first scan's time on a tie.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match held {
        None => out == candidate,
        Some(first) => if first.at <= candidate.at { out == first } else { out == candidate },
    },
))]
pub(super) fn first_restore(held: Option<RestoreMarker>, candidate: RestoreMarker) -> RestoreMarker {
    match held {
        None => candidate,
        Some(first) => {
            if earlier_restore(Some(first.at), candidate.at) { candidate } else { first }
        }
    }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(super) enum RestoreWindow<M> {
    Project,
    Retry,
    Publish(M),
}

/// A touches response, even one with no rows, prevents publishing a concurrent restore.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match earliest {
        None => out is Project,
        Some(marker) => if touch_scans == 0 {
            out == RestoreWindow::Publish(marker)
        } else {
            out is Retry
        },
    },
))]
pub(super) fn restore_window<M>(earliest: Option<M>, touch_scans: usize) -> RestoreWindow<M> {
    match earliest {
        None => RestoreWindow::Project,
        Some(_) if touch_scans > 0 => RestoreWindow::Retry,
        Some(marker) => RestoreWindow::Publish(marker),
    }
}

/// Whether the range from `key` up to `end` holds `key` alone: `end` is the key with one zero byte after it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> end@ == key@.push(0u8),
))]
pub(super) fn names_one_key(end: &[u8], key: &[u8]) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! {
        if end@ == key@.push(0u8) {
            assert(end@.len() == key@.len() + 1);
            assert(end@[key@.len() as int] == 0u8);
        }
    }
    if end.len() == 0 || end.len() - 1 != key.len() || end[end.len() - 1] != 0 {
        return false;
    }
    let mut index = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            end@.len() == key@.len() + 1,
            end@[key@.len() as int] == 0u8,
            index <= key@.len(),
            forall|at: int| 0 <= at < index ==> #[trigger] end@[at] == key@[at],
        decreases key@.len() - index,
    ))]
    while index < key.len() {
        if end[index] != key[index] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(key@.push(0u8)[index as int] == key@[index as int]); }
            return false;
        }
        index += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(end@ =~= key@.push(0u8)); }
    true
}

/// Whether a touch states a transition of its row: it is of the commit `own`, its reader sees the row and no mask hides its
/// origin, every column stood before it, and the page does not start inside its commit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (own && visible && !masked && columns_stood && !resumed),
))]
pub(super) fn states_transition(own: bool, visible: bool, masked: bool, columns_stood: bool, resumed: bool) -> bool {
    own && visible && !masked && columns_stood && !resumed
}

/// The place of the last commit that a page of `limit` commits holds, where it cannot hold all of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> commits > limit,
        out matches Some(last) ==> last < commits && (limit > 0 ==> last + 1 == limit) && (limit == 0 ==> last == 0),
))]
pub(super) fn last_commit(commits: usize, limit: usize) -> Option<usize> {
    if commits <= limit {
        None
    } else if limit > 0 {
        Some(limit - 1)
    } else {
        Some(0)
    }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum DeliveryBudget {
    Fits,
    Retry(usize),
    TooLarge,
}

/// A final indivisible delivery can exceed the requested size but never the transport ceiling.
/// A retry must retain a positive count because zero requests the server maximum.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Fits <==> bytes <= transport && (count <= 1 || bytes <= requested),
        out is TooLarge <==> bytes > transport && count <= 1,
        out is Retry <==> count > 1 && (bytes > transport || bytes > requested),
        out matches DeliveryBudget::Retry(next) ==> 0 < next < count && next == count / 2,
))]
pub(super) fn delivery_budget(count: usize, bytes: usize, requested: usize, transport: usize) -> DeliveryBudget {
    if count > 1 && (bytes > requested || bytes > transport) {
        DeliveryBudget::Retry(count / 2)
    } else if bytes > transport {
        DeliveryBudget::TooLarge
    } else {
        DeliveryBudget::Fits
    }
}

/// The prefix is measured in fragments, but a complete delivery spends just one event.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> remaining > 0 && fragments > 0 && shown + fragments <= held,
    out matches Some((end, left)) ==> end == shown + fragments && end <= held && left + 1 == remaining,
))]
pub(super) fn take_delivery(shown: usize, remaining: usize, fragments: usize, held: usize) -> Option<(usize, usize)> {
    if remaining == 0 || fragments == 0 || shown > held || fragments > held - shown {
        return None;
    }
    Some((shown + fragments, remaining - 1))
}

/// The last nonempty group selected by a positioned page, in fragments.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Tail<D> {
    pub(super) at: u64,
    pub(super) shown: usize,
    pub(super) held: usize,
    pub(super) delivery: Option<D>,
}

/// A shorter prefix ends at its own last commit. Splitting that commit requires its final visible delivery.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match tail {
        None => if count == 0 && total == 0 { Some((through, None)) } else { None },
        Some(last) => if count == 0 || count > total || last.shown == 0 || last.shown > last.held {
            None
        } else if last.shown == last.held {
            Some((if count == total { through } else { last.at }, None))
        } else if count == total {
            None
        } else {
            match last.delivery { Some(d) => Some((last.at, Some(d))), None => None }
        },
    },
))]
pub(super) fn prefix_end<D>(count: usize, total: usize, through: u64, tail: Option<Tail<D>>) -> Option<(u64, Option<D>)> {
    let Some(last) = tail else {
        return if count == 0 && total == 0 { Some((through, None)) } else { None };
    };
    if count == 0 || count > total { return None; }
    if last.shown == 0 || last.shown > last.held { return None; }
    if last.shown < last.held {
        if count == total { return None; }
        let Some(delivery) = last.delivery else { return None; };
        Some((last.at, Some(delivery)))
    } else if count == total {
        Some((through, None))
    } else {
        Some((last.at, None))
    }
}

/// The time of a cut. The empty prefix has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> position > 0,
        out matches Some(time) ==> time == micros,
))]
pub(super) fn cut_time(position: u64, micros: i64) -> Option<i64> {
    if position > 0 { Some(micros) } else { None }
}

/// Whether a read is told whole. A scan that answers the rows of a section leaves the rest to a later page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(scans && sections),
))]
pub(super) fn whole_read(scans: bool, sections: bool) -> bool {
    !scans || !sections
}

/// A private rescan replaces both components of the public cursor together.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match scanned {
        Some((at, key)) => out == (at, Some(key)),
        None => out == (after, receipt),
    },
))]
pub(super) fn scan_cursor<K>(after: u64, receipt: Option<K>, scanned: Option<(u64, K)>) -> (u64, Option<K>) {
    match scanned {
        Some((at, key)) => (at, Some(key)),
        None => (after, receipt),
    }
}

/// Both a private continuation and a delivered event must advance past the previous scan.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (start matches Some((first, later_key)) ==> at > first || (at == first && later_key)),
))]
pub(super) fn scan_advances(at: u64, start: Option<(u64, bool)>) -> bool {
    match start {
        None => true,
        Some((first, later_key)) => at > first || (at == first && later_key),
    }
}

/// The lower event is exclusive and the frontier is inclusive.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (
        (start matches Some((first, later_key)) ==> at > first || (at == first && later_key))
        && (at < end || (at == end && covered_key))
    ),
))]
pub(super) fn in_window(at: u64, start: Option<(u64, bool)>, end: u64, covered_key: bool) -> bool {
    let after_start = scan_advances(at, start);
    after_start && (at < end || (at == end && covered_key))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (owed && inside && !withheld && (visible || images)),
))]
pub(super) fn deliver_touch(owed: bool, inside: bool, withheld: bool, visible: bool, images: bool) -> bool {
    owed && inside && tellable(withheld, visible, images)
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum TouchProjection {
    Skip,
    ClearBefore,
    Keep,
}

/// A drop ends even rows written earlier in its commit.
/// Surviving schema and erasure events cannot use images from the old definition.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Skip <==> !deliverable || (!defined && needs_definition),
    out is ClearBefore <==> deliverable && !defined && !needs_definition,
    out is Keep <==> deliverable && defined,
))]
pub(super) fn project_touch(deliverable: bool, defined: bool, needs_definition: bool) -> TouchProjection {
    if !deliverable || (needs_definition && !defined) {
        TouchProjection::Skip
    } else if defined {
        TouchProjection::Keep
    } else {
        TouchProjection::ClearBefore
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (empty_key && unplaced_erase),
))]
pub(super) fn any_place(empty_key: bool, unplaced_erase: bool) -> bool {
    empty_key && unplaced_erase
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(super) enum TouchAudience<K> {
    Keyed(K),
    Place,
    Table,
}

/// An unplaced erase reaches every follower in scope, but a keyed scan only serves its own interest.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match keyed {
        Some(interest) => out == TouchAudience::Keyed(interest),
        None => if unplaced { out is Table } else { out is Place },
    },
))]
pub(super) fn touch_audience<K>(keyed: Option<K>, unplaced: bool) -> TouchAudience<K> {
    match keyed {
        Some(interest) => TouchAudience::Keyed(interest),
        None if unplaced => TouchAudience::Table,
        None => TouchAudience::Place,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_table && inside && owed),
))]
pub(super) fn deliver_marker(same_table: bool, inside: bool, owed: bool) -> bool {
    same_table && inside && owed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_scope && owed),
))]
pub(super) fn deliver_interest(same_scope: bool, owed: bool) -> bool {
    same_scope && owed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_database && position == event),
))]
pub(super) fn transition_commit(same_database: bool, position: u64, event: u64) -> bool {
    same_database && position == event
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (partial && at == after),
))]
pub(super) fn resumed_commit(at: u64, after: u64, partial: bool) -> bool {
    at == after && partial
}

/// An empty partial scan resumes privately at its event, never at the end of the commit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match boundary {
        Some(key) => out == if empty { Some((through, key)) } else { None },
        None => out is None,
    },
))]
pub(super) fn private_resume<K>(through: u64, boundary: Option<K>, empty: bool) -> Option<(u64, K)> {
    match boundary {
        Some(key) if empty => Some((through, key)),
        Some(_) | None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (partial && last == frontier && !has_cursor),
))]
pub(super) fn needs_event_cursor(partial: bool, last: u64, frontier: u64, has_cursor: bool) -> bool {
    partial && last == frontier && !has_cursor
}

/// Only keyed reads contribute a naming line to the omission evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if keyed { line } else { None },
))]
pub(super) fn naming_line<L>(keyed: bool, line: Option<L>) -> Option<L> {
    if keyed { line } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= requested, out <= available, out == requested || out == available,
))]
pub(super) fn delivery_limit(requested: usize, available: usize) -> usize {
    if requested < available { requested } else { available }
}

/// The count is in deliveries, including all fragments of a single event only once.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires remaining <= limit,
    ensures out + remaining == limit,
))]
pub(super) fn delivery_count(limit: usize, remaining: usize) -> usize {
    limit - remaining
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_unkeyed_erases_without_a_place_reach_all_followers() {
        use TouchAudience::*;
        assert_eq!(touch_audience(Some(7), false), Keyed(7));
        assert_eq!(touch_audience(Some(7), true), Keyed(7));
        assert_eq!(touch_audience(None::<u64>, false), Place);
        assert_eq!(touch_audience(None::<u64>, true), Table);
    }

    #[test]
    fn earliest_restore_keeps_its_own_cap_and_first_reported_time() {
        let marker = restore_marker;
        let first = first_restore(None, marker(2, 9, Some(11)));
        let earlier = first_restore(Some(first), marker(4, 7, None));
        let tied = first_restore(Some(earlier), marker(4, 7, Some(17)));
        let kept = first_restore(Some(tied), marker(1, 8, Some(5)));
        assert_eq!((kept.cap, kept.at, kept.cap_time_micros), (4, 7, None));
    }

    #[test]
    fn only_a_mixed_window_retries() {
        let marker = (3, 7, Some(5));
        assert_eq!(restore_window(None::<u64>, 0), RestoreWindow::Project);
        assert_eq!(restore_window(None::<u64>, 1), RestoreWindow::Project);
        assert_eq!(restore_window(Some(marker), 0), RestoreWindow::Publish(marker));
        assert_eq!(restore_window(Some(marker), 1), RestoreWindow::Retry);
    }

    #[test]
    fn only_a_later_key_advances_within_the_same_commit() {
        assert!(scan_advances(0, None));
        assert!(!scan_advances(4, Some((5, true))));
        assert!(!scan_advances(5, Some((5, false))));
        assert!(scan_advances(5, Some((5, true))));
        assert!(scan_advances(6, Some((5, false))));
    }

    #[test]
    fn private_scan_excludes_its_cursor_and_includes_the_frontier() {
        assert_eq!(scan_cursor(3, Some(4), Some((5, 6))), (5, Some(6)));
        assert!(!in_window(5, Some((5, false)), 5, true));
        assert!(in_window(5, Some((5, true)), 5, true));
        assert!(!in_window(5, Some((5, true)), 5, false));
        assert!(in_window(6, Some((5, false)), 7, false));
        assert_eq!(private_resume(5, Some(6), true), Some((5, 6)));
        assert_eq!(private_resume(5, Some(6), false), None);
        assert!(!needs_event_cursor(true, 5, 5, true));
        assert!(needs_event_cursor(true, 5, 5, false));
    }
}

/// Only an advancing private cursor may replace the one already scanned.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (start matches Some((first, later)) ==> at > first || (at == first && later)),
    out matches Some(cursor) ==> cursor == (at, key),
))]
pub(super) fn advanced_cursor<K>(at: u64, key: K, start: Option<(u64, bool)>) -> Option<(u64, K)> {
    if scan_advances(at, start) { Some((at, key)) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if end > 0 && end <= held { Some(end) } else { None },
))]
pub(super) fn group_end(end: usize, held: usize) -> Option<usize> {
    if end == 0 || end > held { None } else { Some(end) }
}

/// Keep both the original count and the retry bound. The next encoding must be strictly smaller.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if next > 0 && next < count { Some(next) } else { None },
))]
pub(super) fn retry_limit(count: usize, next: usize) -> Option<usize> {
    if next > 0 && next < count { Some(next) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (prior || section),
))]
pub(super) fn includes_section(prior: bool, section: bool) -> bool {
    prior || section
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if read { Some(never) } else { None },
))]
pub(super) fn restore_absence<T>(read: bool, never: T) -> Option<T> {
    if read { Some(never) } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_scan_advances_and_a_retry_shrinks() {
    assert_eq!(advanced_cursor(8, 1, Some((8, false))), None);
    assert_eq!(advanced_cursor(8, 2, Some((8, true))), Some((8, 2)));
    assert_eq!(retry_limit(4, 4), None);
    assert_eq!(retry_limit(4, 2), Some(2));
    assert_eq!(group_end(0, 3), None);
    assert!(includes_section(true, false));
    assert_eq!(restore_absence(false, 7), None);
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if count { counts } else { rows },
))]
pub(crate) fn index_executor<T>(count: bool, counts: T, rows: T) -> T {
    if count { counts } else { rows }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if columnar { columns } else { arrow },
))]
pub(crate) fn primary_executor<T>(columnar: bool, columns: T, arrow: T) -> T {
    if columnar { columns } else { arrow }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if strict { scan } else { pages },
))]
pub(crate) fn page_executor<T>(strict: bool, scan: T, pages: T) -> T {
    if strict { scan } else { pages }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn page_executors_preserve_the_selected_encoding() {
    assert_eq!(page_executor(true, 1, 2), 1);
    assert_eq!(index_executor(false, 3, 4), 4);
    assert_eq!(primary_executor(true, 5, 6), 5);
}
