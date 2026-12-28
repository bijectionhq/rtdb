#![allow(unexpected_cfgs)]

//! The replay reader's decisions: the Lean references are `Logkeeper.Fold.Fold.{following, admits,
//! admitsPagePosition, afterPage, afterTrim}`, bound by the `fold` Link area; their composition (soundness and
//! completeness over every delivery schedule, cleaned-log reads) is proved there once.
//! The retained checkpoint comparison links to RTDB.Recovery.Cover.admitsCheckpoint.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if head < u64::MAX { Some((head as int + 1) as u64) } else { None },
))]
// lean-link: fold = RTDB.Log.ReplayOrder.following
pub fn following(head: u64) -> Option<u64> {
    head.checked_add(1)
}

pub enum Resume {
    Regressed,
    Current,
    Verify,
    Advance(u64),
}

/// A retained record must still be compared at the target. An installed
/// checkpoint without that record already answers its own cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if target < applied {
        Resume::Regressed
    } else if recorded {
        Resume::Verify
    } else if applied == target {
        Resume::Current
    } else {
        Resume::Advance((applied + 1) as u64)
    },
))]
// lean-link: fold = RTDB.Recovery.Tail.resume
pub fn resume(applied: u64, target: u64, recorded: bool) -> Resume {
    if applied > target {
        return Resume::Regressed;
    }
    if recorded {
        return Resume::Verify;
    }
    if applied == target {
        Resume::Current
    } else {
        Resume::Advance(applied + 1)
    }
}

/// After selection at the requested head, the image must reach the last removed position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (predecessor <= through),
))]
// lean-link: fold = RTDB.Recovery.Cover.admitsCheckpoint
pub fn admits_checkpoint(predecessor: u64, through: u64) -> bool {
    predecessor <= through
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (position == next && current_epoch <= entry_epoch),
))]
// lean-link: fold = RTDB.Log.ReplayOrder.admits
pub fn admits_entry(next: u64, position: u64, current_epoch: u64, entry_epoch: u64) -> bool {
    position == next && current_epoch <= entry_epoch
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (floor > 0 && floor <= position && position <= page_head
        && position <= target && position == expected),
))]
// lean-link: fold = RTDB.Log.ReplayOrder.admitsPagePosition
pub fn admits_page_position(floor: u64, page_head: u64, target: u64, expected: u64, position: u64) -> bool {
    floor > 0 && floor <= position && position <= page_head && position <= target && position == expected
}

/// The inclusive distance can exceed both u64 and usize. Narrow only
/// after comparing the distance to the caller's page capacity.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if target < expected {
        0
    } else if target - expected < capacity {
        (target - expected + 1) as usize
    } else {
        capacity
    },
))]
// lean-link: fold = RTDB.Recovery.Tail.pageLimit
pub(super) fn page_limit(expected: u64, target: u64, capacity: usize) -> usize {
    let Some(distance) = target.checked_sub(expected) else { return 0; };
    if distance < capacity as u64 { distance as usize + 1 } else { capacity }
}

pub(super) enum PageStart {
    Read,
    ProbeEnd,
    Trimmed,
    Gap,
    Corrupted,
}

/// A probe is optional only if the stand serving the read still places
/// the requested position in its active segment. A successor promises it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if floor == 0 || page_head + 1 < floor {
        PageStart::Corrupted
    } else if expected < floor {
        PageStart::Trimmed
    } else if !empty {
        PageStart::Read
    } else if probe && active && page_head < expected {
        PageStart::ProbeEnd
    } else {
        PageStart::Gap
    },
))]
// lean-link: fold = RTDB.Log.Page.start
pub(super) fn page_start(floor: u64, page_head: u64, expected: u64, probe: bool, active: bool, empty: bool) -> PageStart {
    if floor == 0 || page_head < floor - 1 {
        return PageStart::Corrupted;
    }
    if expected < floor {
        return PageStart::Trimmed;
    }
    if !empty {
        PageStart::Read
    } else if probe && active && page_head < expected {
        PageStart::ProbeEnd
    } else {
        PageStart::Gap
    }
}

/// Replies from successive quorums need not have monotone commit evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match previous {
        Some(seen) => if head < seen { seen } else { head },
        None => head,
    },
))]
// lean-link: fold = RTDB.Log.Page.observedHead
pub(super) fn observed_head(previous: Option<u64>, head: u64) -> u64 {
    match previous {
        Some(seen) if seen > head => seen,
        _ => head,
    }
}

pub enum PageProgress {
    Complete,
    Fetch(u64),
    Unavailable,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if applied == target {
            PageProgress::Complete
        } else if applied < target && requested_from < applied + 1 {
            PageProgress::Fetch((applied + 1) as u64)
        } else {
            PageProgress::Unavailable
        },
))]
// lean-link: fold = RTDB.Log.ReplayOrder.afterPage
pub fn after_page(requested_from: u64, applied: u64, target: u64) -> PageProgress {
    if applied == target {
        return PageProgress::Complete;
    }
    if applied < target {
        return match following(applied) {
            Some(from) if from > requested_from => PageProgress::Fetch(from),
            _ => PageProgress::Unavailable,
        };
    }
    PageProgress::Unavailable
}

pub(super) enum Delivery<T> {
    Record(T, Option<u64>),
    Regressed,
    Gap,
    Corrupted,
}

/// A read failure belongs to its occurrence. Earlier and later failures
/// cannot justify refusing the position that the caller requested.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if position < expected { regressed } else if position > expected { gap } else { current },
))]
// lean-link: fold = RTDB.Recovery.Tail.refusal
pub(super) fn refusal<T>(expected: u64, position: u64, current: T, regressed: T, gap: T) -> T {
    if position < expected { regressed } else if position > expected { gap } else { current }
}

/// The payload and cursor move together. No rejected occurrence supplies either.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if position < expected {
        Delivery::Regressed
    } else if position > expected {
        Delivery::Gap
    } else if floor == 0 || position < floor || page_head < position || target < position {
        Delivery::Corrupted
    } else {
        Delivery::Record(payload, if position == target { None } else { Some((position + 1) as u64) })
    },
))]
// lean-link: fold = RTDB.Recovery.Tail.deliverRecord
pub(super) fn deliver<T>(
    floor: u64, page_head: u64, target: u64, expected: u64, position: u64, payload: T,
) -> Delivery<T> {
    if !admits_page_position(floor, page_head, target, expected, position) {
        return refusal(expected, position, Delivery::Corrupted, Delivery::Regressed, Delivery::Gap);
    }
    match after_page(expected, position, target) {
        PageProgress::Complete => Delivery::Record(payload, None),
        PageProgress::Fetch(from) => Delivery::Record(payload, Some(from)),
        PageProgress::Unavailable => Delivery::Gap,
    }
}

/// A fast read of an unchanged tip owes the same floor and position
/// checks as replay. A different quorum head withholds the shortcut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        records@.len() == 1 ==> position.requires((records@[0].0,)),
    ensures
        if records@.len() == 1 && head == applied && floor == held_floor {
            exists |point: u64| #[trigger] position.ensures((records@[0].0,), point) &&
                out == if 0 < floor <= applied && point == applied { Some(records@[0].1) } else { None }
        } else {
            out is None
        },
))]
pub(super) fn unchanged<P: Copy, T, F: Fn(P) -> u64>(
    applied: u64, held_floor: u64, floor: u64, head: u64, records: Vec<(P, T)>, position: F,
) -> Option<T> {
    if head != applied || floor != held_floor || records.len() != 1 {
        return None;
    }
    let mut remaining = records;
    let (at, bytes) = remaining.pop()?;
    let point = position(at);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(position.ensures((at,), point));
        assert(at == records@[0].0);
    }
    match deliver(floor, head, applied, applied, point, bytes) {
        Delivery::Record(payload, None) => Some(payload),
        _ => None,
    }
}

pub enum TrimProgress {
    RetainPrefix,
    Restart,
    Unavailable,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if verify == Some(requested_from) && requested_from <= target && floor == requested_from + 1 {
            TrimProgress::RetainPrefix
        } else if requested_from < floor && floor - 1 <= target {
            TrimProgress::Restart
        } else {
            TrimProgress::Unavailable
        },
))]
// lean-link: fold = RTDB.Log.ReplayOrder.afterTrim
pub fn after_trim(requested_from: u64, verify: Option<u64>, target: u64, floor: u64) -> TrimProgress {
    if requested_from >= floor {
        return TrimProgress::Unavailable;
    }
    let checkpoint = floor - 1;
    if checkpoint > target {
        TrimProgress::Unavailable
    } else if requested_from == checkpoint && verify == Some(checkpoint) {
        TrimProgress::RetainPrefix
    } else {
        TrimProgress::Restart
    }
}

/// Target includes obligations learned on discarded attempts. A probe
/// asks for one new position. A head pass drains one captured bound.
#[derive(Clone, Copy)]
pub(super) enum Pass {
    Target(u64),
    Probe,
    Head(u64),
}

pub(super) enum Span {
    Through(u64),
    Probe,
}

/// A seal makes the next record mandatory, even on a one-position probe.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match pass {
        Pass::Target(n) => Span::Through(n),
        Pass::Head(n) => Span::Through(n),
        Pass::Probe => match newest {
            Some(base) => if base <= from { Span::Probe } else { Span::Through(from) },
            None => Span::Through(from),
        },
    },
))]
// lean-link: fold = RTDB.Log.Retained.span
pub(super) fn retained_span(pass: Pass, from: u64, newest: Option<u64>) -> Span {
    match pass {
        Pass::Target(n) | Pass::Head(n) => Span::Through(n),
        Pass::Probe => match newest {
            Some(base) if from >= base => Span::Probe,
            _ => Span::Through(from),
        },
    }
}

pub(super) enum Continuation {
    Complete,
    Gap,
    Next(Pass),
}

/// A successful read must cover its entire promise. The first target
/// may already be the floor predecessor. An empty active probe then
/// suffices. Following a captured head never chases concurrent appends.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match head {
        None => if end + 1 != from {
            Continuation::Gap
        } else {
            match pass {
                Pass::Target(n) => if end == n { Continuation::Next(Pass::Probe) } else { Continuation::Gap },
                Pass::Head(_) => Continuation::Gap,
                Pass::Probe => match newest {
                    Some(base) => if base <= from { Continuation::Complete } else { Continuation::Gap },
                    None => Continuation::Gap,
                },
            }
        },
        Some(seen) => {
            let through = match pass {
                Pass::Target(n) => n,
                Pass::Head(n) => n,
                Pass::Probe => from,
            };
            if from == 0 || from > end || end != through || seen < end {
                Continuation::Gap
            } else if pass != Pass::Head(end) && end < seen {
                Continuation::Next(Pass::Head(seen))
            } else {
                match newest {
                    Some(base) => if end < base { Continuation::Next(Pass::Probe) } else { Continuation::Complete },
                    None => Continuation::Complete,
                }
            }
        },
    },
))]
// lean-link: fold = RTDB.Log.Retained.advance
pub(super) fn retained_next(pass: Pass, from: u64, end: u64, head: Option<u64>, newest: Option<u64>) -> Continuation {
    let span = retained_span(pass, from, newest);
    let Some(seen) = head else {
        if following(end) != Some(from) { return Continuation::Gap; }
        return match (pass, span) {
            (Pass::Target(n), _) if n == end => Continuation::Next(Pass::Probe),
            (_, Span::Probe) => Continuation::Complete,
            _ => Continuation::Gap,
        };
    };
    let through = match span {
        Span::Through(n) => n,
        Span::Probe => from,
    };
    if from == 0 || end < from || end != through || end > seen {
        return Continuation::Gap;
    }
    if !matches!(pass, Pass::Head(_)) && seen > end {
        return Continuation::Next(Pass::Head(seen));
    }
    match newest {
        Some(base) if base > end => Continuation::Next(Pass::Probe),
        _ => Continuation::Complete,
    }
}

/// A trim must pass the first unread position of this attempt. Probes
/// and head passes already cover the requested target, so no trim
/// beyond their cursor can still serve it. A retry preserves every
/// obligation, including evidence from the discarded partial read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if last + 1 < trimmed && trimmed - 1 <= target {
        match pass {
            Pass::Target(promised) => Some(match head {
                Some(seen) => if promised < seen { seen } else { promised },
                None => promised,
            }),
            _ => None,
        }
    } else {
        None
    },
))]
// lean-link: fold = RTDB.Log.Retained.retry
pub(super) fn retained_retry(
    pass: Pass, last: u64, target: u64, trimmed: u64, head: Option<u64>,
) -> Option<u64> {
    let Pass::Target(promised) = pass else { return None; };
    let Some(unread) = following(last) else { return None; };
    match after_trim(unread, None, target, trimmed) {
        TrimProgress::Restart => Some(observed_head(head, promised)),
        _ => None,
    }
}

/// The simulation oracle of `Logkeeper.Fold.Fold.replay_sound` and `replay_complete`: over every delivery schedule of
/// up to four deliveries (any order, duplicates, gaps, stale and later epochs) from every checkpoint of a four-entry
/// log, the reader holds the fold of a prefix, and in-order pages from its next position then reach the target.
#[cfg(all(test, not(verus_keep_ghost)))]
mod fold_oracle {
    use super::*;

    #[test]
    fn unchanged_reads_the_projected_position_of_the_only_row() {
        let page = || vec![((3, 5), "payload")];
        assert_eq!(unchanged(5, 2, 2, 5, page(), |p| p.1), Some("payload"));
        assert_eq!(unchanged(5, 2, 2, 5, page(), |p| p.0), None);
    }

    #[test]
    fn page_limit_covers_the_last_position_without_overflow() {
        assert_eq!(page_limit(7, 6, 128), 0);
        assert_eq!(page_limit(0, u64::MAX, 0), 0);
        assert_eq!(page_limit(0, u64::MAX, usize::MAX), usize::MAX);
        assert_eq!(page_limit(u64::MAX - 128, u64::MAX, 128), 128);
        assert_eq!(page_limit(u64::MAX - 127, u64::MAX, 128), 128);
        assert_eq!(page_limit(u64::MAX, u64::MAX, 128), 1);
    }

    const LOG: [u64; 4] = [1, 2, 4, 8];

    #[test]
    fn retained_range_distinguishes_a_seal_an_active_probe_and_an_empty_target() {
        assert!(matches!(retained_next(Pass::Target(4), 5, 4, None, Some(6)), Continuation::Next(Pass::Probe)));
        assert!(matches!(retained_span(Pass::Probe, 5, Some(6)), Span::Through(5)));
        assert!(matches!(retained_next(Pass::Probe, 5, 4, None, Some(6)), Continuation::Gap));
        assert!(matches!(retained_next(Pass::Probe, 5, 4, None, None), Continuation::Gap));
        assert!(matches!(retained_next(Pass::Probe, 5, 5, Some(5), Some(6)), Continuation::Next(Pass::Probe)));
        assert!(matches!(retained_span(Pass::Probe, 6, Some(6)), Span::Probe));
        assert!(matches!(retained_next(Pass::Probe, 6, 5, None, Some(6)), Continuation::Complete));
    }

    #[test]
    fn retained_range_carries_partial_evidence_over_trim_but_does_not_chase_new_writes() {
        assert_eq!(retained_retry(Pass::Target(4), 1, 4, 3, Some(7)), Some(7));
        assert_eq!(retained_retry(Pass::Target(7), 3, 4, 5, Some(6)), Some(7));
        assert_eq!(retained_retry(Pass::Target(4), 2, 4, 3, Some(7)), None);
        assert_eq!(retained_retry(Pass::Target(4), 3, 4, 3, Some(7)), None);
        assert_eq!(retained_retry(Pass::Target(4), 2, 4, 6, None), None);
        assert_eq!(retained_retry(Pass::Head(7), 4, 4, 5, Some(6)), None);
        assert_eq!(retained_retry(Pass::Probe, 7, 4, 5, None), None);
        assert_eq!(retained_retry(Pass::Target(u64::MAX), u64::MAX, u64::MAX, 1, None), None);
        assert!(matches!(retained_next(Pass::Target(7), 5, 6, Some(9), Some(5)), Continuation::Gap));
        assert!(matches!(retained_next(Pass::Target(7), 5, 7, Some(9), Some(5)), Continuation::Next(Pass::Head(9))));
        assert!(matches!(retained_next(Pass::Head(9), 8, 9, Some(12), Some(5)), Continuation::Complete));
        let last = u64::MAX;
        assert!(matches!(retained_next(Pass::Head(last), last, last, Some(last), Some(last)), Continuation::Complete));
    }

    #[test]
    fn a_checkpoint_can_meet_the_trim_exactly_but_cannot_leave_one_missing_record() {
        assert!(admits_checkpoint(24, 24));
        assert!(admits_checkpoint(24, 30));
        assert!(!admits_checkpoint(25, 24));
        assert!(admits_checkpoint(u64::MAX, u64::MAX));
    }

    fn prefix(applied: u64) -> u64 {
        LOG[..applied as usize].iter().sum()
    }

    fn step(state: (u64, u64, u64), (position, epoch): (u64, u64)) -> (u64, u64, u64) {
        let (applied, current, summary) = state;
        match following(applied) {
            Some(next) if admits_entry(next, position, current, epoch) =>
                (applied + 1, epoch, summary + LOG[(position - 1) as usize]),
            _ => state,
        }
    }

    fn schedules(length: usize) -> Vec<Vec<(u64, u64)>> {
        let deliveries: Vec<(u64, u64)> = (1..=LOG.len() as u64).flat_map(|p| (0..3).map(move |e| (p, e))).collect();
        (0..length).fold(vec![vec![]], |acc, _| acc.iter().flat_map(|s| deliveries.iter().map(move |d| {
            let mut next = s.clone();
            next.push(*d);
            next
        })).collect())
    }

    #[test]
    fn every_schedule_holds_a_prefix_and_in_order_pages_complete_it() {
        for length in 0..=4 {
            for schedule in schedules(length) {
                for checkpoint in 0..=LOG.len() as u64 {
                    let mut state = (checkpoint, 1, prefix(checkpoint));
                    for delivery in &schedule {
                        state = step(state, *delivery);
                        assert!(state.0 <= LOG.len() as u64 && state.2 == prefix(state.0), "unsound at {schedule:?}");
                    }
                    let target = LOG.len() as u64;
                    let mut requested = state.0;
                    loop {
                        match after_page(requested, state.0, target) {
                            PageProgress::Complete => break,
                            PageProgress::Fetch(from) => {
                                assert_eq!(from, state.0 + 1);
                                requested = from;
                                state = step(state, (from, state.1));
                            }
                            PageProgress::Unavailable => panic!("a legal history stalled at {schedule:?}"),
                        }
                    }
                    assert_eq!((state.0, state.2), (target, prefix(target)));
                }
            }
        }
    }

    #[test]
    fn only_a_verified_checkpoint_survives_a_trim_without_reopening() {
        let checkpoint = u64::MAX - 1;
        assert!(matches!(after_trim(checkpoint, Some(checkpoint), checkpoint, u64::MAX), TrimProgress::RetainPrefix));
        for verify in [None, Some(checkpoint - 1)] {
            assert!(matches!(after_trim(checkpoint, verify, checkpoint, u64::MAX), TrimProgress::Restart));
        }
        assert!(matches!(after_trim(0, Some(0), 0, 0), TrimProgress::Unavailable));
        assert!(matches!(after_trim(u64::MAX, Some(u64::MAX), u64::MAX, u64::MAX), TrimProgress::Unavailable));
    }

    /// The oracle of `Logkeeper.Fold.Fold.afterTrim_reads`: once a trim cleaned the reader's next position, the reader
    /// is served exactly the reads the cleaned log serves (`clean_reads`: from the checkpoint at `floor - 1` on), and a
    /// read exactly at the checkpoint, which the decision once refused, restarts.
    #[test]
    fn a_trim_serves_exactly_the_cleaned_reads() {
        let n = LOG.len() as u64;
        for floor in 1..=n + 1 {
            for target in 0..=n {
                for requested in 0..floor {
                    for verify in [None, Some(requested)] {
                        let served = !matches!(after_trim(requested, verify, target, floor), TrimProgress::Unavailable);
                        assert_eq!(served, floor - 1 <= target, "floor {floor}, target {target}, from {requested}");
                    }
                }
            }
        }
        assert!(matches!(after_trim(3, None, 5, 6), TrimProgress::Restart));
    }
}
