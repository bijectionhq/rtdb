//! Pure terminal-standing, drop-envelope, loss-envelope, resume-predecessor, incident-quarantine,
//! and unborn-retirement decisions for `cell/src/lifecycle/pool_heads.rs`.
//!
//! `verification/verus/w8_acs_steps` mounts this file and `rust/crates/cell` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a sealed terminal decision's `retain_for` duration agrees with `retain_until_micros` presence.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == ((retain_for > 0) == has_retain_until),
))]
pub fn terminal_retention_consistent(retain_for: u64, has_retain_until: bool) -> bool {
    (retain_for > 0) == has_retain_until
}

/// Whether a committed `End` head requires reading a create-only terminal seal evidence record.
#[cfg_attr(verus_keep_ghost, verus_spec(needs =>
    ensures
        needs == (is_terminal_with_memo || is_split),
))]
pub fn sealed_terminal_needs_evidence(is_terminal_with_memo: bool, is_split: bool) -> bool {
    is_terminal_with_memo || is_split
}

/// Whether a drop envelope's `End` head carries an empty memo and matches the target pool.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (memo_empty && pool_matches),
))]
pub fn drop_envelope_header_valid(memo_empty: bool, pool_matches: bool) -> bool {
    memo_empty && pool_matches
}

/// Whether a parked `Drop` envelope matches the committed `End` head's database, version, cut, and quarantine scope.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (selected_none && db_matches && version_follows && cut_matches && quarantine_version_ok),
))]
pub fn parked_drop_envelope_valid(
    selected_none: bool,
    db_matches: bool,
    version_follows: bool,
    cut_matches: bool,
    quarantine_version_ok: bool,
) -> bool {
    selected_none && db_matches && version_follows && cut_matches && quarantine_version_ok
}

/// Whether a `HotDrop` envelope with no held batch matches an empty fenced segment ending at `predecessor_end`.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (selected_none && db_matches && end_eq_predecessor),
))]
pub fn hot_drop_empty_tail_valid(
    selected_none: bool,
    db_matches: bool,
    end_eq_predecessor: bool,
) -> bool {
    selected_none && db_matches && end_eq_predecessor
}

/// Whether a candidate batch seal from a quarantine incident is a valid distinct guess for the disputed segment.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (previous_lt_last && signed_for_segment && differs_from_latest),
))]
pub fn disputed_batch_candidate_valid(
    previous_lt_last: bool,
    signed_for_segment: bool,
    differs_from_latest: bool,
) -> bool {
    previous_lt_last && signed_for_segment && differs_from_latest
}

/// Whether the pool and completeness checks of a declared-loss envelope pass.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (pool_matches && evidence_complete),
))]
pub fn loss_envelope_tail_valid(pool_matches: bool, evidence_complete: bool) -> bool {
    pool_matches && evidence_complete
}

/// Whether re-reading the head after an unsettled annex CAS confirms that `next` landed after `expected_version`.
#[cfg_attr(verus_keep_ghost, verus_spec(confirmed =>
    ensures
        confirmed == (standing_matches && reread_version > expected_version),
))]
pub fn standing_reread_confirms_commit(
    standing_matches: bool,
    reread_version: u64,
    expected_version: u64,
) -> bool {
    standing_matches && reread_version > expected_version
}

/// Whether completing a `Resume` sees the selected successor epoch seated on a `Open` head.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (epoch_matches && is_hot),
))]
pub fn resume_complete_predecessor_valid(epoch_matches: bool, is_hot: bool) -> bool {
    epoch_matches && is_hot
}

/// Whether withdrawing a `Resume` sees a selected resume standing on a parked `Sealed` head.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (has_selected && is_cold),
))]
pub fn resume_withdraw_predecessor_valid(has_selected: bool, is_cold: bool) -> bool {
    has_selected && is_cold
}

/// Whether quarantining a live head must use `QuarantineUnseatedResume` (resuming on a parked `Sealed` head).
#[cfg_attr(verus_keep_ghost, verus_spec(unseated =>
    ensures
        unseated == (is_resuming && is_cold),
))]
pub fn incident_quarantine_unseated_resume(is_resuming: bool, is_cold: bool) -> bool {
    is_resuming && is_cold
}

/// Whether an open move fence during `read_for_attach` is an adopted `PreparedFork` targeting this pool.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (is_prepared_fork && is_adopted && dest_matches),
))]
pub fn attach_move_fence_valid(
    is_prepared_fork: bool,
    is_adopted: bool,
    dest_matches: bool,
) -> bool {
    is_prepared_fork && is_adopted && dest_matches
}

/// Whether an `Occupied` reply from `retire_unborn` matches the expected database and reserved feed key.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (same_db && same_feed_key),
))]
pub fn retire_unborn_occupied_matches(same_db: bool, same_feed_key: bool) -> bool {
    same_db && same_feed_key
}

/// Whether `record_quarantine` retries judging an incident after a `HeadMoved` conflict within attempt budget.
#[cfg_attr(verus_keep_ghost, verus_spec(retry =>
    ensures
        retry == (attempt < max_attempts && is_head_moved),
))]
pub fn quarantine_retry_continues(
    attempt: usize,
    max_attempts: usize,
    is_head_moved: bool,
) -> bool {
    attempt < max_attempts && is_head_moved
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (open && !quarantined),
))]
pub(super) fn resume_open(open: bool, quarantined: bool) -> bool {
    open && !quarantined
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (scoped || fenced),
))]
pub(super) fn drop_decided(scoped: bool, fenced: bool) -> bool {
    scoped || fenced
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (last == end && same_chain),
))]
pub(super) fn fenced_batch(last: u64, end: u64, same_chain: bool) -> bool {
    last == end && same_chain
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (database && follows && predecessor == cut && successor),
))]
pub(super) fn loss_header(database: bool, follows: bool, predecessor: u64, cut: u64, successor: bool) -> bool {
    database && follows && predecessor == cut && successor
}

/// Only an absent or retired predecessor rules out its seal without reading a head.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!missing && !retired),
))]
pub(super) fn predecessor_gone(missing: bool, retired: bool) -> bool {
    missing || retired
}
