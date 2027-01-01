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

/// An unsettled flush is retried without reporting a stalled erase.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !flush_unsettled))]
pub(super) fn report_stall(flush_unsettled: bool) -> bool {
    !flush_unsettled
}

/// Choice between reusing a previous failure's retry deadline or acting immediately.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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

/// A reading can be reused when its mark is own-only and no erases remain unresolved.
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

/// A replacement after loss without an ancestor must read its birth image.
/// Otherwise this ledger starts after both the inherited version and the birth root.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> (after_loss && !has_ancestor),
    out matches Some(at) ==> {
        &&& (inherited matches Some(parent) ==> parent <= at)
        &&& (root matches Some(frontier) ==> frontier <= at)
        &&& (at == 0 || inherited == Some(at) || root == Some(at))
    },
))]
pub(super) fn ledger_birth_step(
    after_loss: bool, has_ancestor: bool, inherited: Option<u64>, root: Option<u64>,
) -> Option<u64> {
    if after_loss && !has_ancestor { return None; }
    let parent = match inherited { Some(at) => at, None => 0 };
    let frontier = match root { Some(at) => at, None => 0 };
    Some(if parent > frontier { parent } else { frontier })
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum EraseReading<T> {
    Settled,
    Due(T),
    NotEntered { birth: Option<u64> },
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct MissingLedgerEntry;

/// Only an erase strictly after a known birth must be accounted for by this ledger.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match reading {
    EraseReading::Settled => out == Ok(None),
    EraseReading::Due(deadline) => out == Ok(Some(deadline)),
    EraseReading::NotEntered { birth } => out == if (birth matches Some(at) && at < closed) {
        Err(MissingLedgerEntry)
    } else { Ok(None) },
}))]
pub(super) fn overdue_step<T>(reading: EraseReading<T>, closed: u64) -> Result<Option<T>, MissingLedgerEntry> {
    match reading {
        EraseReading::Settled => Ok(None),
        EraseReading::Due(deadline) => Ok(Some(deadline)),
        EraseReading::NotEntered { birth: Some(at) } if at < closed => Err(MissingLedgerEntry),
        EraseReading::NotEntered { .. } => Ok(None),
    }
}

/// Computes whether a database has pending floor collection work for its due report.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (root_moved || (has_raised && match behind {
            Some((time, collected)) => time || collected,
            None => true,
        })),
))]
pub fn floor_collection_pending(root_moved: bool, has_raised: bool, behind: Option<(bool, bool)>) -> bool {
    if root_moved { return true; }
    if !has_raised { return false; }
    // Nobody could say what the cell has in force.
    let Some((time, collected)) = behind else { return true };
    time || collected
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

#[test]
fn resolution_resumes_at_the_folded_part() {
    assert!(resolution_part_matches(None, 4) && resolution_part_matches(Some(5), 5));
    assert!(!resolution_part_matches(Some(5), 4) && !resolution_part_matches(Some(5), 6));
}

/// An unknown floor time still needs attention.
/// Collection can only be owed below both the raised floor and the floor in force.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 == (match time { None => true, Some(t) => t < raised_time }),
        out.1 <==> collected < (if raised < in_force { raised } else { in_force }),
))]
pub fn history_behind(
    time: Option<i64>, raised_time: i64, collected: u64, raised: u64, in_force: u64,
) -> (bool, bool) {
    let time_behind = match time {
        None => true,
        Some(t) => t < raised_time,
    };
    (time_behind, collected < raised && collected < in_force)
}

#[cfg(test)]
mod history_tests {
    use super::*;

    #[test]
    fn collection_stops_at_the_lower_floor_independently_of_time() {
        assert_eq!(history_behind(None, 0, 3, 5, 3), (true, false));
        assert_eq!(history_behind(Some(-1), 0, 3, 3, 5), (true, false));
        assert_eq!(history_behind(Some(0), 0, 2, 5, 3), (false, true));
        assert_eq!(history_behind(Some(1), 0, 2, 3, 5), (false, true));
    }
}
