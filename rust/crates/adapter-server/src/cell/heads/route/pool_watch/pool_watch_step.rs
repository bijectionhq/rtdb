//! Pure decisions for pool watch.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum TransportFailure<T> {
    Internal,
    Item(T),
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum EvidenceFailure {
    Incomplete,
    Forward,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Applied {
    Consumed,
    AwaitingPredecessor,
    PageFull,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ReplayEnd {
    Continue,
    Complete,
}

/// A lost range takes precedence even over a page at the replay ceiling.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match gap {
        Some(lost) => Err(lost),
        None => Ok(if more { ReplayEnd::Continue } else { ReplayEnd::Complete }),
    },
))]
pub(super) fn replay_end<G>(gap: Option<G>, more: bool) -> Result<ReplayEnd, G> {
    if let Some(lost) = gap { return Err(lost); }
    if more { Ok(ReplayEnd::Continue) } else { Ok(ReplayEnd::Complete) }
}

/// The first item fits or is refused. A spill can only follow a nonempty prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Some) <==> (0 < index < limit),
        out matches Some(smaller) ==> smaller == index && 0 < smaller < limit,
))]
pub(super) fn retry_limit(index: usize, limit: usize) -> Option<usize> {
    if index == 0 || index >= limit { return None; }
    Some(index)
}

/// A full page still probes for clipping with a zero limit. Only silence stops the probes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is None) <==> (silent == 0),
        out matches Some(left) ==> if used <= capacity { used + left == capacity } else { left == 0 },
))]
pub(super) fn due_limit(silent: usize, used: usize, capacity: usize) -> Option<usize> {
    if silent == 0 { return None; }
    Some(if used < capacity { capacity - used } else { 0 })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !silent ==> out == budget,
        silent && remaining > 0 ==> out + 1 == remaining,
        silent && remaining == 0 ==> out == 0,
))]
pub(super) fn silence_left(remaining: usize, silent: bool, budget: usize) -> usize {
    if !silent { return budget; }
    if remaining == 0 { 0 } else { remaining - 1 }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum TerminalFrame<G, B> {
    Orphan,
    Absent,
    Covering(G),
    Exact(G, B),
}

/// A held batch without the genesis needed to check it cannot be published.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match (last, held) {
        (None, None) => TerminalFrame::Absent,
        (None, Some(_)) => TerminalFrame::Orphan,
        (Some(g), None) => TerminalFrame::Covering(g),
        (Some(g), Some(b)) => TerminalFrame::Exact(g, b),
    },
))]
pub(crate) fn terminal_form<G, B>(last: Option<G>, held: Option<B>) -> TerminalFrame<G, B> {
    match last {
        None => if held.is_some() { TerminalFrame::Orphan } else { TerminalFrame::Absent },
        Some(genesis) => match held {
            Some(batch) => TerminalFrame::Exact(genesis, batch),
            None => TerminalFrame::Covering(genesis),
        },
    }
}

/// A present terminal segment carries a batch exactly when the tag says Exact.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if exact == (batch is Some) { Some((genesis, batch)) } else { None },
))]
pub(crate) fn open_terminal<G, B>(exact: bool, genesis: G, batch: Option<B>) -> Option<(G, Option<B>)> {
    if exact != batch.is_some() { return None; }
    Some((genesis, batch))
}

/// A committed checkpoint or one at another cut does not supply fence evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (sealed && through == at && same_chain),
))]
pub(crate) fn checkpoint_at(sealed: bool, through: u64, at: u64, same_chain: bool) -> bool {
    through == at && same_chain && sealed
}

/// The cut and serving scope independently name the cursor database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (cell && pool && scope_id && cut_id && epoch > 0 && epoch <= version),
))]
// lean-link: watch_opening = RTDB.Read.WatchOpening.cursorScope
pub(crate) fn cursor_scope(cell: bool, pool: bool, scope_id: bool, cut_id: bool, epoch: u64, version: u64) -> bool {
    cell && pool && scope_id && cut_id && epoch != 0 && epoch <= version
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match prior { None => true, Some(v) => v < next },
))]
// lean-link: watch_opening = RTDB.Read.WatchOpening.headAdvances
pub(crate) fn head_advances(prior: Option<u64>, next: u64) -> bool {
    match prior {
        None => true,
        Some(version) => next > version,
    }
}

/// A request-supplied cursor does not prove membership. A prior change on this page does.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (held != Some(true) && !listed),
))]
pub(super) fn needs_audience(held: Option<bool>, listed: bool) -> bool {
    !listed && !matches!(held, Some(true))
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum HeadCut {
    Keep,
    Replace(Option<i64>),
}

/// Only a declared loss can move the committed cursor back. A prior time belongs to its exact position.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match prior {
        None => HeadCut::Replace(time),
        Some((old, stamp)) =>
            if old > at && !lost { HeadCut::Keep }
            else if old == at && time is None { HeadCut::Replace(stamp) }
            else { HeadCut::Replace(time) },
    },
))]
pub(super) fn head_cut(prior: Option<(u64, Option<i64>)>, at: u64, time: Option<i64>, lost: bool) -> HeadCut {
    if let Some((old, stamp)) = prior {
        if !lost && at < old { return HeadCut::Keep; }
        if at == old && time.is_none() { return HeadCut::Replace(stamp); }
    }
    HeadCut::Replace(time)
}

/// An idle writer's repeated seal can advance only on a fresh quorum observation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == {
        let candidate = match quorum {
            Some(point) => point,
            None => if commit < last { commit } else { last },
        };
        let newer = match prior { None => true, Some(old) => old < candidate };
        if (advance || quorum is Some) && base <= candidate && newer { Some(candidate) } else { None }
    },
))]
pub(super) fn seal_cut(
    advance: bool, quorum: Option<u64>, commit: u64, last: u64, base: u64, prior: Option<u64>,
) -> Option<u64> {
    let at = match quorum {
        Some(position) => position,
        None if advance => if commit > last { last } else { commit },
        None => return None,
    };
    if at < base { return None; }
    if let Some(old) = prior {
        if at <= old { return None; }
    }
    Some(at)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_database && same_key),
))]
pub(super) fn accepts_birth(same_database: bool, same_key: bool) -> bool {
    same_database && same_key
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (applied is Consumed && row_due),
))]
pub(super) fn notify_due(applied: Applied, row_due: bool) -> bool {
    row_due && matches!(applied, Applied::Consumed)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (count > 0 && count <= limit),
))]
pub(crate) fn split_extent(count: usize, limit: usize) -> bool {
    count != 0 && count <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!parent && distinct == count),
))]
pub(crate) fn split_children(parent: bool, distinct: usize, count: usize) -> bool {
    distinct == count && !parent
}

/// An undelivered prior advance takes precedence even over a missing observation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if overdue { Err(incomplete) } else { Ok(change) },
))]
pub(super) fn observe_head<T, E>(overdue: bool, change: Option<T>, incomplete: E) -> Result<Option<T>, E> {
    if overdue { Err(incomplete) } else { Ok(change) }
}

/// The remainder of the held segment is needed only for a predecessor gap.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if applied is AwaitingPredecessor { held } else { None },
))]
pub(super) fn predecessor<T>(applied: Applied, held: Option<T>) -> Option<T> {
    match applied {
        Applied::AwaitingPredecessor => held,
        Applied::Consumed | Applied::PageFull => None,
    }
}

/// A full page leaves the predecessor undelivered, just as a further gap does.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (rest is Consumed),
))]
pub(super) fn retry_head(rest: Applied) -> bool {
    matches!(rest, Applied::Consumed)
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn fits(length: usize, limit: usize) -> bool { length <= limit }
pub(crate) open spec fn failure<T>(first: Option<T>) -> TransportFailure<T> {
    match first {
        Some(item) => TransportFailure::Item(item),
        None => TransportFailure::Internal,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if committed { scope } else { None },
))]
pub(crate) fn counter_scope<T>(committed: bool, scope: Option<T>) -> Option<T> {
    if committed { scope } else { None }
}

/// A cursor never lowers the starting cut, and a seal never lowers the recorded end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match observed {
        Some(position) => if floor < position { position } else { floor },
        None => floor,
    },
))]
// lean-link: watch_opening = RTDB.Read.WatchOpening.headProgress
pub(crate) fn head_progress(floor: u64, observed: Option<u64>) -> u64 {
    if let Some(position) = observed {
        if position > floor { return position; }
    }
    floor
}

/// An unseen live head is news only when requested by id. An unseen end is always news.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if by_id || ended { 0u64 } else { version },
))]
// lean-link: watch_opening = RTDB.Read.WatchOpening.unheldVersion
pub(crate) fn unheld_version(by_id: bool, ended: bool, version: u64) -> u64 {
    if ended || by_id { 0 } else { version }
}

/// A stated version, including zero, takes precedence over the unheld policy.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match known { Some(version) => version, None => unheld },
))]
// lean-link: watch_opening = RTDB.Read.WatchOpening.heldVersion
pub(crate) fn held_version(known: Option<u64>, unheld: u64) -> u64 {
    match known {
        Some(version) => version,
        None => unheld,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fits(length, limit),
))]
pub(crate) fn transport_fits(length: usize, limit: usize) -> bool {
    length <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == failure(first),
))]
pub(crate) fn transport_failure<T>(first: Option<T>) -> TransportFailure<T> {
    match first { Some(item) => TransportFailure::Item(item), None => TransportFailure::Internal }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match *result { Ok(allowed) => Some(allowed), Err(_) => None },
))]
pub(crate) fn read_grant<E>(result: &Result<bool, E>) -> Option<bool> {
    match result { Ok(allowed) => Some(*allowed), Err(_) => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if forked { fork } else { ordinary },
))]
pub(crate) fn lifecycle<T>(forked: bool, ordinary: T, fork: T) -> T {
    if forked { fork } else { ordinary }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Incomplete) <==> (corrupt || equivocated),
))]
pub(crate) fn seal_failure(corrupt: bool, equivocated: bool) -> EvidenceFailure {
    if corrupt || equivocated { EvidenceFailure::Incomplete } else { EvidenceFailure::Forward }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Forward) <==> other_replication,
))]
pub(crate) fn genesis_failure(other_replication: bool) -> EvidenceFailure {
    if other_replication { EvidenceFailure::Forward } else { EvidenceFailure::Incomplete }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_cell && covered),
))]
pub(crate) fn resume_allowed(same_cell: bool, covered: bool) -> bool {
    same_cell && covered
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count > 0),
))]
pub(crate) fn ranges_present(count: usize) -> bool {
    count > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Some) <==> bytes@.len() == 16,
        out matches Some(id) ==> (forall|j: int| 0 <= j < 16 ==> #[trigger] id@[j] == bytes@[j]),
))]
pub(crate) fn database_bytes(bytes: &[u8]) -> Option<[u8; 16]> {
    if bytes.len() != 16 { return None; }
    let mut id = [0u8; 16];
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            bytes@.len() == 16,
            i <= 16,
            forall|j: int| 0 <= j < i ==> #[trigger] id@[j] == bytes@[j],
        decreases 16 - i,
    ))]
    while i < 16 {
        id[i] = bytes[i];
        i += 1;
    }
    Some(id)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn disclosure_requires_membership_and_due_probes_require_delivery() {
        assert!(needs_audience(None, false));
        assert!(needs_audience(Some(false), false));
        assert!(!needs_audience(Some(false), true));
        assert!(!needs_audience(Some(true), false));
        assert!(!accepts_birth(false, true));
        assert!(!accepts_birth(true, false));
        assert!(accepts_birth(true, true));
        assert!(notify_due(Applied::Consumed, true));
        assert!(!notify_due(Applied::Consumed, false));
        assert!(!notify_due(Applied::PageFull, true));
        assert!(!notify_due(Applied::AwaitingPredecessor, true));
    }

    #[test]
    fn only_a_loss_lowers_the_cut_and_a_stamp_never_moves_with_it() {
        use HeadCut::*;
        let held = Some((7, Some(41)));
        assert_eq!(head_cut(held, 6, None, false), Keep);
        assert_eq!(head_cut(held, 6, None, true), Replace(None));
        assert_eq!(head_cut(held, 7, None, false), Replace(Some(41)));
        assert_eq!(head_cut(held, 7, Some(42), true), Replace(Some(42)));
        assert_eq!(head_cut(held, 8, None, false), Replace(None));
    }

    #[test]
    fn a_duplicate_seal_needs_a_quorum_and_only_a_newer_cut_can_raise_the_cursor() {
        assert_eq!(seal_cut(false, None, 9, 8, 7, None), None);
        assert_eq!(seal_cut(false, Some(7), 6, 8, 7, None), Some(7));
        assert_eq!(seal_cut(true, None, 9, 8, 7, Some(7)), Some(8));
        assert_eq!(seal_cut(true, None, 6, 8, 7, None), None);
        assert_eq!(seal_cut(true, Some(8), 9, 9, 7, Some(8)), None);
    }

    #[test]
    fn replay_refuses_a_gap_even_at_the_ceiling_and_only_retries_a_strict_prefix() {
        for more in [false, true] {
            assert_eq!(replay_end(Some(42), more), Err(42));
        }
        assert_eq!(replay_end(None::<u8>, true), Ok(ReplayEnd::Continue));
        assert_eq!(replay_end(None::<u8>, false), Ok(ReplayEnd::Complete));
        assert_eq!(retry_limit(0, 64), None);
        assert_eq!(retry_limit(64, 64), None);
        assert_eq!(retry_limit(63, 64), Some(63));
        assert_eq!(retry_limit(1, 2), Some(1));
    }

    #[test]
    fn a_full_page_checks_for_clipping_but_consecutive_silence_stops_the_walk() {
        assert_eq!(due_limit(2, 128, 128), Some(0));
        assert_eq!(due_limit(2, 127, 128), Some(1));
        let last = silence_left(2, true, 2);
        assert_eq!(silence_left(last, false, 2), 2);
        assert_eq!(due_limit(silence_left(last, true, 2), 0, 128), None);
        assert_eq!(silence_left(0, true, 2), 0);
    }

    #[test]
    fn cursor_scope_and_version_bound_the_next_head() {
        assert!(cursor_scope(true, true, true, true, 1, 1));
        assert!(!cursor_scope(true, true, true, true, 0, 1));
        assert!(!cursor_scope(true, true, true, true, 2, 1));
        for missing in 0..4 {
            assert!(!cursor_scope(missing != 0, missing != 1, missing != 2, missing != 3, 1, 1));
        }
        assert!(head_advances(None, 0));
        assert!(head_advances(Some(0), 1));
        assert!(!head_advances(Some(1), 0));
        assert!(!head_advances(Some(u64::MAX), u64::MAX));
        assert!(!split_extent(0, 2));
        assert!(!split_extent(3, 2));
        assert!(split_extent(2, 2));
        assert!(!split_children(true, 2, 2));
        assert!(!split_children(false, 1, 2));
        assert!(split_children(false, 2, 2));
    }

    #[test]
    fn terminal_frames_preserve_the_batch_and_refuse_both_tag_mismatches() {
        use TerminalFrame::*;
        assert_eq!(terminal_form(None::<u8>, None::<u8>), Absent);
        assert_eq!(terminal_form(None::<u8>, Some(5)), Orphan);
        assert_eq!(terminal_form(Some(3), None::<u8>), Covering(3));
        assert_eq!(terminal_form(Some(3), Some(5)), Exact(3, 5));
        assert_eq!(open_terminal(true, 3, Some(5)), Some((3, Some(5))));
        assert_eq!(open_terminal(false, 3, None::<u8>), Some((3, None)));
        assert_eq!(open_terminal(false, 3, Some(5)), None);
        assert_eq!(open_terminal(true, 3, None::<u8>), None);
        assert!(checkpoint_at(true, 0, 0, true));
        assert!(!checkpoint_at(false, 0, 0, true));
        assert!(!checkpoint_at(true, 0, 1, true));
        assert!(!checkpoint_at(true, 0, 0, false));
    }

    #[test]
    fn a_gap_must_be_filled_before_the_new_head_can_be_retried() {
        use Applied::*;
        for change in [None, Some(41)] {
            assert_eq!(observe_head(true, change, 9), Err(9));
            assert_eq!(observe_head(false, change, 9), Ok(change));
            assert_eq!(predecessor(AwaitingPredecessor, change), change);
            assert_eq!(predecessor(Consumed, change), None);
            assert_eq!(predecessor(PageFull, change), None);
        }
        assert!(retry_head(Consumed));
        assert!(!retry_head(PageFull));
        assert!(!retry_head(AwaitingPredecessor));
    }

    #[test]
    fn cursors_and_seals_only_advance_the_point() {
        assert_eq!(head_progress(7, None), 7);
        assert_eq!(head_progress(7, Some(0)), 7);
        assert_eq!(head_progress(7, Some(7)), 7);
        assert_eq!(head_progress(7, Some(u64::MAX)), u64::MAX);
        assert_eq!(head_progress(u64::MAX, Some(7)), u64::MAX);
    }

    #[test]
    fn a_held_version_overrides_the_live_and_terminal_defaults() {
        for by_id in [false, true] {
            for ended in [false, true] {
                let fallback = unheld_version(by_id, ended, 42);
                assert_eq!(held_version(None, fallback), if by_id || ended { 0 } else { 42 });
                assert_eq!(held_version(Some(0), fallback), 0);
                assert_eq!(held_version(Some(41), fallback), 41);
            }
        }
    }
}
