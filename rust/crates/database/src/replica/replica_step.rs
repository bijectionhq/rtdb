//! Pure verified decision steps and state machines for `rtdb-database::replica`.
//!
//! Covers bounded push-feed capacity clamping, burst coalescing and lag accounting, applied-head admission,
//! cut-wait wake readiness, served-claim coverage, replica following and tail-publish
//! eligibility, mask-backoff ceiling detection, certified-hint monotonicity, and the answer of an ended prefix.
//!
//! `verification/verus/w12_csde_steps` mounts this file and `rust/crates/database` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Clamps push-feed channel capacity to at least 1.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 1usize,
        requested >= 1usize ==> out == requested,
        requested == 0usize ==> out == 1usize,
))]
pub fn push_feed_capacity(requested: usize) -> usize {
    if requested >= 1 {
        requested
    } else {
        1
    }
}

/// Whether `next` replaces `latest` during push-burst coalescing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (same_db && next_lsn > latest_lsn),
))]
pub fn coalesce_replaces_latest(
    same_db: bool,
    next_lsn: u64,
    latest_lsn: u64,
) -> bool {
    same_db && next_lsn > latest_lsn
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    same_db && next_lsn > latest_lsn ==> out == next,
    !same_db || next_lsn <= latest_lsn ==> out == latest,
))]
pub(super) fn coalesced_batch<T>(same_db: bool, next_lsn: u64, latest_lsn: u64, next: T, latest: T) -> T {
    if coalesce_replaces_latest(same_db, next_lsn, latest_lsn) { next } else { latest }
}

/// A renewed claim on a held head does not renew the age of its rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    held_back ==> out == shown,
    !held_back ==> out == seen,
))]
pub(super) fn published_age<T>(held_back: bool, shown: T, seen: T) -> T {
    if held_back { shown } else { seen }
}

#[cfg(test)]
#[test]
fn burst_and_publication_keep_the_right_snapshot() {
    assert_eq!(coalesced_batch(false, 4, 3, 5, 6), 6);
    assert_eq!(coalesced_batch(true, 3, 3, 5, 6), 6);
    assert_eq!(coalesced_batch(true, 4, 3, 5, 6), 5);
    assert_eq!(published_age(true, 4, 7), 4);
    assert_eq!(published_age(false, 4, 7), 7);
}

/// Saturating addition of skipped push notification counts across coalesced lag events.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (total as int + skipped as int <= u64::MAX as int) ==> out as int == total as int + skipped as int,
        (total as int + skipped as int > u64::MAX as int) ==> out == u64::MAX,
))]
pub fn coalesced_skipped_add(total: u64, skipped: u64) -> u64 {
    if total <= u64::MAX - skipped {
        total + skipped
    } else {
        u64::MAX
    }
}

/// Whether an `AppliedHead` admits a read requiring `min_cut`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_head && cut_position >= min_cut),
))]
pub fn applied_head_admits(has_head: bool, cut_position: u64, min_cut: u64) -> bool {
    has_head && cut_position >= min_cut
}

/// Whether `wait_for_cut` stops waiting on the watch update (ended, head reached, or faulted).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (ended || is_head_or_faulted),
))]
pub fn wait_cut_ready(ended: bool, is_head_or_faulted: bool) -> bool {
    ended || is_head_or_faulted
}

/// Whether a kept `Claimed` record still covers `position` without needing renewal or re-checking.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_asked && same_position && before_renew && !lapsed),
))]
pub fn claimed_covers_position(
    is_asked: bool,
    same_position: bool,
    before_renew: bool,
    lapsed: bool,
) -> bool {
    is_asked && same_position && before_renew && !lapsed
}

/// Whether a replica turn still actively follows its log (neither regressed nor ended).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!has_regressed && !ended),
))]
pub fn replica_following(has_regressed: bool, ended: bool) -> bool {
    !has_regressed && !ended
}

/// Log wakeups for one turn. Commands and the unread deadline remain independent.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) struct Wakeups {
    pub(super) certified: bool,
    pub(super) push: bool,
    pub(super) masks: bool,
    pub(super) look: bool,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.look <==> (!regressed && !ended),
    out.certified <==> (out.look && tail),
    out.push <==> (out.look && subscribed),
    out.masks <==> (out.look && held_back),
))]
pub(super) fn wakeups(regressed: bool, ended: bool, tail: bool, subscribed: bool, held_back: bool) -> Wakeups {
    let look = replica_following(regressed, ended);
    Wakeups { certified: look && tail, push: look && subscribed, masks: look && held_back, look }
}

/// Whether mask-refresh backoff just reached `ceiling` for the first time (triggering a warning).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (pause == ceiling && !(before matches Some(b) && b == ceiling)),
))]
pub fn mask_backoff_hit_ceiling(pause: u64, before: Option<u64>, ceiling: u64) -> bool {
    match before {
        Some(b) => pause == ceiling && b != ceiling,
        None => pause == ceiling,
    }
}

/// Whether `publish` treats the replica as still following the unended tail.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!ended && !has_fault),
))]
pub fn publish_follows_tail(ended: bool, has_fault: bool) -> bool {
    !ended && !has_fault
}

/// Loss of any notifications overrides the latest retained batch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> skipped == 0,
    out matches Some(count) ==> count == skipped,
))]
pub(super) fn burst_lag(skipped: u64) -> Option<u64> {
    if skipped == 0 { None } else { Some(skipped) }
}

/// A missing mask warrants another ledger read only while the replica can still publish.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> due && !ended))]
pub(super) fn refresh_masks_due(due: bool, ended: bool) -> bool {
    due && !ended
}

/// Whether a certified position strictly advances the watch high-water mark.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> position > highest,
))]
pub fn hint_should_advance(position: u64, highest: u64) -> bool {
    position > highest
}

/// Whether a replica that could not read its log answers with the prefix it holds: the log has no writer and no fault.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (ended && !has_regressed && has_committed),
))]
pub fn prefix_answers(ended: bool, has_regressed: bool, has_committed: bool) -> bool {
    ended && !has_regressed && has_committed
}

/// Only a successful head read renews the age of the prefix.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(super) enum ProgressRead { Fresh, Retained }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match read {
    Ok(()) => out == Ok(ProgressRead::Fresh),
    Err(error) => out == if ended && !regressed && committed { Ok(ProgressRead::Retained) } else { Err(error) },
}))]
pub(super) fn progress_read<E>(read: Result<(), E>, ended: bool, regressed: bool, committed: bool) -> Result<ProgressRead, E> {
    match read {
        Ok(()) => Ok(ProgressRead::Fresh),
        Err(_) if prefix_answers(ended, regressed, committed) => Ok(ProgressRead::Retained),
        Err(error) => Err(error),
    }
}

/// Only a failed push without a regression may fall through to a fresh head read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match read {
        Ok(()) => out == Ok(true),
        Err(error) => out == if regressed { Err(error) } else { Ok(false) },
    },
))]
pub(super) fn pushed_step<E>(read: Result<(), E>, regressed: bool) -> Result<bool, E> {
    match read {
        Ok(()) => Ok(true),
        Err(error) if regressed => Err(error),
        Err(_) => Ok(false),
    }
}

#[cfg(test)]
mod push_tests {
    use super::{ProgressRead, burst_lag, progress_read, pushed_step, refresh_masks_due, wakeups};

    #[test]
    fn retry_suppresses_certification_but_stopping_suppresses_every_log_wakeup() {
        let retry = wakeups(false, false, false, true, true);
        assert!(!retry.certified && retry.push && retry.masks && retry.look);
        for (regressed, ended) in [(true, false), (false, true)] {
            let stopped = wakeups(regressed, ended, true, true, true);
            assert!(!stopped.certified && !stopped.push && !stopped.masks && !stopped.look);
        }
    }

    #[test]
    fn only_a_sound_ended_prefix_survives_a_failed_progress_read_without_renewal() {
        assert_eq!(progress_read(Ok::<_, u8>(()), false, false, true), Ok(ProgressRead::Fresh));
        assert_eq!(progress_read(Err(7), true, false, true), Ok(ProgressRead::Retained));
        assert_eq!(progress_read(Err(7), true, true, true), Err(7));
        assert_eq!(progress_read(Err(7), false, false, true), Err(7));
        assert_eq!(progress_read(Err(7), true, false, false), Err(7));
    }

    #[test]
    fn a_lag_preserves_even_a_saturated_count() {
        assert_eq!(burst_lag(0), None);
        assert_eq!(burst_lag(1), Some(1));
        assert_eq!(burst_lag(u64::MAX), Some(u64::MAX));
    }

    #[test]
    fn an_ended_replica_never_refreshes_masks() {
        assert!(refresh_masks_due(true, false));
        assert!(!refresh_masks_due(false, false));
        assert!(!refresh_masks_due(true, true));
        assert!(!refresh_masks_due(false, true));
    }

    #[test]
    fn only_a_recoverable_push_failure_asks_for_the_head() {
        assert_eq!(pushed_step(Ok::<_, u8>(()), false), Ok(true));
        assert_eq!(pushed_step(Err(7), false), Ok(false));
        assert_eq!(pushed_step(Err(7), true), Err(7));
    }
}
