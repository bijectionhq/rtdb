//! Pure verified decision steps for `writer/src/pipeline/erasure.rs`.
//!
//! Covers hot-tenure standing, unmasked-erase visibility, family-closure fast paths and
//! error wrapping, retry pacing, ancestry probes, lost-mark ownership, overdue unsettled
//! classification, collection-pending gating, and due-report authority checks.
//!
//! `verification/verus/coord_engine_steps` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Hot tenure stands only when the segment belongs to the log's database and matches the observed head.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (same_db && observed_matches),
))]
pub fn standing_tenure_matches(same_db: bool, observed_matches: bool) -> bool {
    same_db && observed_matches
}

/// Choice between reusing a previous failure's retry deadline or acting immediately.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PauseSelect {
    UseFailedNext,
    Immediate,
}

/// Reuse both the deadline and the backoff interval only for the same erase.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is UseFailedNext <==> (failed == erase),
        out is Immediate <==> (failed != erase),
))]
pub fn finish_pause_select(failed: u64, erase: u64) -> PauseSelect {
    if failed == erase {
        PauseSelect::UseFailedNext
    } else {
        PauseSelect::Immediate
    }
}

/// A writer has its own masks, even when a reader has already caught up.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match folded {
        None => None,
        Some((at, reader_holds)) => match writer_holds {
            Some(true) => None,
            Some(false) => Some(at),
            None => if reader_holds { None } else { Some(at) },
        },
    }),
))]
pub fn unmasked_erase_version(folded: Option<(u64, bool)>, writer_holds: Option<bool>) -> Option<u64> {
    let (at, reader_holds) = folded?;
    let holds = match writer_holds {
        Some(held) => held,
        None => reader_holds,
    };
    if holds { None } else { Some(at) }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_reader_cannot_cover_a_writer_or_delay_a_new_erase() {
    assert_eq!(unmasked_erase_version(Some((0, true)), Some(false)), Some(0));
    assert_eq!(unmasked_erase_version(Some((0, false)), Some(true)), None);
    assert_eq!(unmasked_erase_version(Some((0, true)), None), None);
    assert_eq!(unmasked_erase_version(Some((0, false)), None), Some(0));
    assert_eq!(finish_pause_select(0, 0), PauseSelect::UseFailedNext);
    assert_eq!(finish_pause_select(0, 1), PauseSelect::Immediate);
}

/// Fast path of `hold_family_closure_keeping`: requires an existing reading whose mark is own-only with no unresolved erases.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (has_reading && all_own && !has_unresolved),
))]
pub fn fast_closure_ready(has_reading: bool, all_own: bool, has_unresolved: bool) -> bool {
    has_reading && all_own && !has_unresolved
}

/// Whether a family-closure failure is wrapped into `FAMILY_ERASE_UNRESOLVED` rather than passed through.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (has_unresolved && !is_flush_unsettled && has_authority),
))]
pub fn family_erase_wrap_cause(
    has_unresolved: bool,
    is_flush_unsettled: bool,
    has_authority: bool,
) -> bool {
    has_unresolved && !is_flush_unsettled && has_authority
}

/// Whether the retry pause for an unmasked erase has elapsed (`remaining_nanos == 0`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> remaining_nanos == 0,
))]
pub fn publish_unmasked_due(remaining_nanos: u128) -> bool {
    remaining_nanos == 0
}

/// Validates that the ledger's recorded resolution part count matches the expected next part.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> match expected { Some(e) => actual == e, None => true },
))]
pub fn resolution_part_matches(expected: Option<u64>, actual: u64) -> bool {
    match expected {
        Some(e) => actual == e,
        None => true,
    }
}

/// Post-burst family resolution runs only when an unresolved erase is owed and the prefix is settled.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (has_unresolved && prefix_settled),
))]
pub fn should_resolve_after_burst(has_unresolved: bool, prefix_settled: bool) -> bool {
    has_unresolved && prefix_settled
}

/// Inherited erase recording runs only when nothing is unresolved, the prefix is settled, and the pause has elapsed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (!has_unresolved && prefix_settled && remaining_nanos == 0),
))]
pub fn inherited_erase_ready(
    has_unresolved: bool,
    prefix_settled: bool,
    remaining_nanos: u128,
) -> bool {
    !has_unresolved && prefix_settled && remaining_nanos == 0
}

/// Ancestry disposal probing is needed only when the database has ancestors and the write erases.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (!ancestors_empty && submits_erase),
))]
pub fn ancestry_probe_needed(ancestors_empty: bool, submits_erase: bool) -> bool {
    !ancestors_empty && submits_erase
}

/// A followed pipeline after a successor rebase must move forward and cover the prior witness.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (forward && covers_witness),
))]
pub fn followed_pipeline_valid(forward: bool, covers_witness: bool) -> bool {
    forward && covers_witness
}

/// Whether a lost-mark recovery classifies the ledger as silently empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (!has_proved && reads_as_never_erased),
))]
pub fn lost_mark_is_silent(has_proved: bool, reads_as_never_erased: bool) -> bool {
    !has_proved && reads_as_never_erased
}

/// Tag mirroring `rtdb_erase_ledger::erase_ledger::Unsettled`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum UnsettledTag {
    Nothing,
    Due,
    NotEntered,
}

/// Action after consulting `MaskingMarks::earliest_unsettled` for a closed erase.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum OverdueAction {
    None,
    ReturnDue,
    MissingLedgerEntry,
}

/// Resolves an `Unsettled` ledger lookup against whether the database was born before the closed erase.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is ReturnDue <==> tag is Due,
        out is MissingLedgerEntry <==> tag is NotEntered && born_below_closed,
        out is None <==> (tag is Nothing || (tag is NotEntered && !born_below_closed)),
))]
pub fn overdue_unsettled_action(tag: UnsettledTag, born_below_closed: bool) -> OverdueAction {
    match tag {
        UnsettledTag::Nothing => OverdueAction::None,
        UnsettledTag::Due => OverdueAction::ReturnDue,
        UnsettledTag::NotEntered => {
            if born_below_closed {
                OverdueAction::MissingLedgerEntry
            } else {
                OverdueAction::None
            }
        }
    }
}

/// Computes whether a database has pending floor collection work for its due report.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        root_moved ==> out,
        !root_moved && !has_raised ==> !out,
        !root_moved && has_raised && !has_seat ==> out,
        !root_moved && has_raised && has_seat ==> (
            out <==> (!head_observed || !has_retained_history || history_time_behind || collected_below_bound)
        ),
))]
#[allow(clippy::too_many_arguments)]
pub fn floor_collection_pending(
    root_moved: bool,
    has_raised: bool,
    has_seat: bool,
    head_observed: bool,
    has_retained_history: bool,
    history_time_behind: bool,
    collected_below_bound: bool,
) -> bool {
    if root_moved {
        true
    } else if !has_raised {
        false
    } else if !has_seat || !head_observed || !has_retained_history {
        true
    } else {
        history_time_behind || collected_below_bound
    }
}

/// Whether a read masking mark already covers the owed erase at `position`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (mark_erase matches Some(at) && at >= position),
))]
pub fn unmarked_already_covered(mark_erase: Option<u64>, position: u64) -> bool {
    match mark_erase {
        Some(at) => at >= position,
        None => false,
    }
}

/// Pre-await writer authority check before building a due report.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (has_authority && !fence_seen),
))]
pub fn report_authority_valid(has_authority: bool, fence_seen: bool) -> bool {
    has_authority && !fence_seen
}

/// Post-await writer authority check before emitting a built due report.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (live_epoch == Some(expected_epoch)
            && position_head_version == expected_epoch
            && !fence_seen),
))]
pub fn report_still_valid(
    live_epoch: Option<u64>,
    expected_epoch: u64,
    position_head_version: u64,
    fence_seen: bool,
) -> bool {
    match live_epoch {
        Some(live) => live == expected_epoch && position_head_version == expected_epoch && !fence_seen,
        None => false,
    }
}

/// Whether erase-ledger subject growth triggers a capacity incident.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (held > before && (!charged || !room_free)),
))]
pub fn ledger_growth_incident(
    held: usize,
    before: usize,
    charged: bool,
    room_free: bool,
) -> bool {
    held > before && (!charged || !room_free)
}

/// A missing reflected prefix covers no position, including zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match newest {
        None => None,
        Some(position) => match reflected {
            Some(through) if position <= through => None,
            _ => Some(position),
        },
    }),
))]
pub fn unreflected_erase(newest: Option<u64>, reflected: Option<u64>) -> Option<u64> {
    match (newest, reflected) {
        (Some(position), Some(through)) if position > through => Some(position),
        (Some(position), None) => Some(position),
        _ => None,
    }
}

/// Copies may precede the decision only when it has one arm and cannot observe its own preparation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!validation && !reads_copies && !alternative),
))]
pub fn may_prepare_copies(validation: bool, reads_copies: bool, alternative: bool) -> bool {
    !(validation || reads_copies || alternative)
}

/// A batch that fits exactly stays in the erase record.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (limit < bytes)))]
pub fn copies_need_parts(bytes: u64, limit: u64) -> bool {
    bytes > limit
}

/// Once preparation has begun, write every full part and drain even a short final part.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (waiting && (last || limit <= bytes)),
))]
pub fn write_copy_part(waiting: bool, last: bool, bytes: u64, limit: u64) -> bool {
    waiting && (last || bytes >= limit)
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn held_copies_drain_only_a_prepared_batch_and_resume_at_the_folded_part() {
    assert!(!may_prepare_copies(false, true, false));
    assert!(!may_prepare_copies(false, false, true));
    assert!(!may_prepare_copies(true, false, false));
    assert!(may_prepare_copies(false, false, false));
    assert!(!copies_need_parts(7, 7) && copies_need_parts(8, 7));
    assert!(write_copy_part(true, false, 7, 7));
    assert!(write_copy_part(true, true, 1, 7));
    assert!(!write_copy_part(true, false, 1, 7));
    assert!(!write_copy_part(false, true, 0, 7));
    assert!(resolution_part_matches(None, 4) && resolution_part_matches(Some(5), 5));
    assert!(!resolution_part_matches(Some(5), 4) && !resolution_part_matches(Some(5), 6));
}
