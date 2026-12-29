//! Pure terminal, Resume and incident decisions for `cell/src/lifecycle/pool_heads.rs`.
//!
//! `verification/verus/w8_acs_steps` mounts this file and `rust/crates/cell` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What an id says about a birth under it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum BirthSlot {
    /// Nothing was born, and an attempt can still be.
    Free,
    /// A database stands or stood. One that was sealed or lost names a successor.
    Held,
    /// Retired before birth, for good.
    Fenced,
    /// Born and dropped, for good.
    Dropped,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl BirthSlot {
    /// Whether no database lives under the id and none ever will.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out <==> (self is Fenced || self is Dropped),
    ))]
    pub fn is_over(self) -> bool { matches!(self, Self::Fenced | Self::Dropped) }
}

/// The recorded standing, without the data of the database or its successor.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum StandingKind { Live, Unborn, Dropped, Sealed, Lost }

/// A sealed or lost database still names its successor. Only an absent standing permits a fresh birth.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Free) <==> (standing is None),
        (out is Fenced) <==> standing == Some(StandingKind::Unborn),
        (out is Dropped) <==> standing == Some(StandingKind::Dropped),
        (out is Held) <==> (standing == Some(StandingKind::Live)
            || standing == Some(StandingKind::Sealed) || standing == Some(StandingKind::Lost)),
))]
pub(super) fn slot(standing: Option<StandingKind>) -> BirthSlot {
    match standing {
        None => BirthSlot::Free,
        Some(StandingKind::Unborn) => BirthSlot::Fenced,
        Some(StandingKind::Dropped) => BirthSlot::Dropped,
        Some(StandingKind::Live | StandingKind::Sealed | StandingKind::Lost) => BirthSlot::Held,
    }
}

/// Whether a sealed terminal decision's `retain_for` duration agrees with `retain_until_micros` presence.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == ((retain_for > 0) == has_retain_until),
))]
pub fn terminal_retention_consistent(retain_for: u64, has_retain_until: bool) -> bool {
    (retain_for > 0) == has_retain_until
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

/// Whether a fault that the writer of `epoch` met says something of the log as it stands. `last` is the epoch of the last writer
/// that had the seat. A later one read the log back before it took the seat.
#[cfg_attr(verus_keep_ghost, verus_spec(stands =>
    ensures stands <==> !ended && last <= epoch,
))]
pub(super) fn incident_stands(ended: bool, epoch: u64, last: u64) -> bool {
    !ended && last <= epoch
}

/// A damaged log need not supply a position for a quarantine or move refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match read { Ok(at) => out == at, Err(_) => out == 0 },
))]
pub(super) fn mark_position_step<E>(read: Result<u64, E>) -> u64 {
    match read { Ok(at) => at, Err(_) => 0 }
}

#[cfg(test)]
mod position_tests {
    #[test]
    fn only_a_failed_read_substitutes_zero() {
        assert_eq!(super::mark_position_step(Ok::<_, ()>(19)), 19);
        assert_eq!(super::mark_position_step(Err(())), 0);
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == if ended == 0 { 0int } else { ended as int - 1 },
))]
pub(super) fn drop_predecessor(ended: u64) -> u64 {
    ended.saturating_sub(1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> !same_database || !same_digest,
))]
pub(super) fn terminal_binding(same_database: bool, same_digest: bool) -> bool {
    same_database && same_digest
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> !same_standing || !same_successor || !complete,
))]
pub(super) fn loss_order_matches(same_standing: bool, same_successor: bool, complete: bool) -> bool {
    same_standing && same_successor && complete
}

/// Only an absent head substitutes the initial standing at revision zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        head is Some ==> Some(out) == head,
        head is None ==> out == (0u64, initial),
))]
pub(super) fn standing_or_unborn<S>(head: Option<(u64, S)>, initial: S) -> (u64, S) {
    match head {
        Some(pair) => pair,
        None => (0, initial),
    }
}
