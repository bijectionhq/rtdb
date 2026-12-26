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

/// Reuses the previous failure's backoff tick only when retrying the same erase position.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is UseFailedNext <==> (has_failed && same_erase),
        out is Immediate <==> (!has_failed || !same_erase),
))]
pub fn finish_pause_select(has_failed: bool, same_erase: bool) -> PauseSelect {
    if has_failed && same_erase {
        PauseSelect::UseFailedNext
    } else {
        PauseSelect::Immediate
    }
}

/// Selects the unmasked erase position from the folded notice and whether the active writer or reader masks cover it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        folded is None ==> out is None,
        folded matches Some(at) ==> (
            (has_writer && !writer_holds) || (!has_writer && !reader_holds) ==> out == Some(at)
        ),
        folded matches Some(_) ==> (
            (has_writer && writer_holds) || (!has_writer && reader_holds) ==> out is None
        ),
))]
pub fn unmasked_erase_version(
    has_writer: bool,
    folded: Option<u64>,
    writer_holds: bool,
    reader_holds: bool,
) -> Option<u64> {
    let at = folded?;
    let holds = if has_writer { writer_holds } else { reader_holds };
    if holds { None } else { Some(at) }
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
