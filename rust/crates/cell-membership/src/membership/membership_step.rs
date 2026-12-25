//! Pure verified decision steps for `membership.rs`.
//!
//! Covers summary/log monotonicity, retained log slicing, coverage completeness,
//! lease/cache/follower liveness, schema-eligibility windowing, dispatch settlement,
//! refresher/follower role selection, compaction floor planning, and gossip parent routing.
//!
//! `verification/verus/coord_engine_steps` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Checks that a membership summary's floor, checkpoint, and log tip agree with its retained log.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (log_through == summary_through
            && log_floor <= checkpoint
            && checkpoint <= summary_through),
))]
pub fn summary_log_consistent(
    log_through: u64,
    summary_through: u64,
    log_floor: u64,
    checkpoint: u64,
) -> bool {
    log_through == summary_through && log_floor <= checkpoint && checkpoint <= summary_through
}

/// Coverage is complete only when every summary lease joined a valid advertisement and the census was complete.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (joined_len == lease_len && summary_complete),
))]
pub fn coverage_complete(joined_len: usize, lease_len: usize, summary_complete: bool) -> bool {
    joined_len == lease_len && summary_complete
}

/// A member record in a view is live only while both the view is fresh and its lease runs past `now`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (view_fresh && expires_at > now),
))]
pub fn member_record_live(view_fresh: bool, expires_at: i64, now: i64) -> bool {
    view_fresh && expires_at > now
}

/// A follower counts as live only while the view is fresh, its lease runs past `now`, and it is not draining.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (view_fresh && expires_at > now && !draining),
))]
pub fn follower_live(view_fresh: bool, expires_at: i64, now: i64, draining: bool) -> bool {
    view_fresh && expires_at > now && !draining
}

/// A member enters the zone cache table only when it serves cache and is not draining.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (!draining && serves_cache),
))]
pub fn cache_peer_eligible(draining: bool, serves_cache: bool) -> bool {
    !draining && serves_cache
}

/// Among two advertisements sharing a cache rank id, the strictly later lease expiry wins.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> held_expires < next_expires,
))]
pub fn cache_entry_newer(held_expires: i64, next_expires: i64) -> bool {
    held_expires < next_expires
}

/// A membership log accepts only the immediate successor of its current version.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (current_through < u64::MAX && delta_version == current_through + 1),
))]
pub fn delta_follows(current_through: u64, delta_version: u64) -> bool {
    current_through < u64::MAX && delta_version == current_through + 1
}

/// Whether a pool's view is still missing members (the control pool has no membership view).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (!is_control && (!has_view || !coverage_complete)),
))]
pub fn pool_view_incomplete(is_control: bool, has_view: bool, coverage_complete: bool) -> bool {
    !is_control && (!has_view || !coverage_complete)
}

/// Number of entries drained from the retained log prefix when raising its floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= entry_len,
        next_floor <= current_floor ==> out == 0,
        next_floor > current_floor ==> (out as int == if (next_floor - current_floor) as int <= entry_len as int {
            (next_floor - current_floor) as int
        } else {
            entry_len as int
        }),
))]
pub fn log_floor_drop(current_floor: u64, next_floor: u64, entry_len: usize) -> usize {
    if next_floor <= current_floor {
        0
    } else {
        let diff = next_floor - current_floor;
        let max_drop = entry_len as u64;
        if diff <= max_drop {
            diff as usize
        } else {
            entry_len
        }
    }
}

/// Computes the ring start index `k` steps counter-clockwise from `mine` on a ring of size `len`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        len > 0,
        mine < len,
    ensures
        out < len,
        k >= len ==> out == mine,
        k < len && mine >= k ==> out == mine - k,
        k < len && mine < k ==> out == len - (k - mine),
))]
pub fn neighbor_window_start(mine: usize, len: usize, k: usize) -> usize {
    let step = if k < len { k } else { len };
    if mine >= step {
        mine - step
    } else {
        len - (step - mine)
    }
}

/// Computes the bounded neighbor window length `min(2 * k, len)`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        k <= usize::MAX / 2,
    ensures
        out <= len,
        out <= 2 * k,
        out == if 2 * k < len { 2 * k } else { len as int },
))]
pub fn neighbor_window_count(len: usize, k: usize) -> usize {
    let two_k = 2 * k;
    if two_k < len { two_k } else { len }
}

/// A named writer's exact standing is judged only within its own cell and pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (same_pool && same_cell),
))]
pub fn subject_in_scope(same_pool: bool, same_cell: bool) -> bool {
    same_pool && same_cell
}

/// A view replacement proceeds only when the held version matches the expected current version.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (held == expected),
))]
pub fn replace_matches_expected(held: Option<u64>, expected: Option<u64>) -> bool {
    match (held, expected) {
        (Some(a), Some(b)) => a == b,
        (None, None) => true,
        _ => false,
    }
}

/// Decision after a dispatch probe settles without finding a live peer yet.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum DispatchStepOutcome {
    NoEligibleMember,
    RetryOuter,
    ContinueWait,
}

/// Judges a settled dispatch probe against caller budget, probe completeness, and publication completeness.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is NoEligibleMember <==> (!budget_expired && (probe_complete || complete_pub_empty)),
        out is RetryOuter <==> !(!budget_expired && (probe_complete || complete_pub_empty)) && probe_expired,
        out is ContinueWait <==> !(!budget_expired && (probe_complete || complete_pub_empty)) && !probe_expired,
))]
pub fn dispatch_settlement_outcome(
    budget_expired: bool,
    probe_complete: bool,
    complete_pub_empty: bool,
    probe_expired: bool,
) -> DispatchStepOutcome {
    if !budget_expired && (probe_complete || complete_pub_empty) {
        DispatchStepOutcome::NoEligibleMember
    } else if probe_expired {
        DispatchStepOutcome::RetryOuter
    } else {
        DispatchStepOutcome::ContinueWait
    }
}

/// First-stage routing of a node's periodic membership refresh tick.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RefreshAction {
    Follow,
    RefreshThenRecover,
    RefreshAndCheckPublish,
}

/// Routes a node refresh tick to follow, authority-recover, or refresher-publish check.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Follow <==> (draining || (view_fresh && !is_refresher)),
        out is RefreshThenRecover <==> (!draining && !view_fresh),
        out is RefreshAndCheckPublish <==> (!draining && view_fresh && is_refresher),
))]
pub fn refresh_role_action(
    draining: bool,
    view_fresh: bool,
    is_refresher: bool,
) -> RefreshAction {
    if draining {
        RefreshAction::Follow
    } else if !view_fresh {
        RefreshAction::RefreshThenRecover
    } else if is_refresher {
        RefreshAction::RefreshAndCheckPublish
    } else {
        RefreshAction::Follow
    }
}

/// Whether a refresher may skip publishing after reading an authoritative fresh, complete summary.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        heartbeat_ms >= 0,
    ensures
        out <==> (view_fresh && coverage_complete
            && ((now as int + heartbeat_ms as int <= i64::MAX as int
                && refresh_by as int > now as int + heartbeat_ms as int)
                || !is_first_refresher)),
))]
pub fn should_skip_publish(
    view_fresh: bool,
    coverage_complete: bool,
    refresh_by: i64,
    now: i64,
    heartbeat_ms: i64,
    is_first_refresher: bool,
) -> bool {
    if !view_fresh || !coverage_complete {
        return false;
    }
    let has_margin = if now > i64::MAX - heartbeat_ms {
        false
    } else {
        refresh_by > now + heartbeat_ms
    };
    has_margin || !is_first_refresher
}

/// Compaction checkpoint and floor plan for a published membership summary.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct CompactionPlan {
    pub compacts: bool,
    pub checkpoint: u64,
    pub log_floor: u64,
}

/// Advances checkpoint to `through` and raises `log_floor` to the previous checkpoint
/// once `through - checkpoint >= compact_every`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        through >= checkpoint,
        compact_every > 0,
    ensures
        out.compacts <==> through - checkpoint >= compact_every,
        out.compacts ==> out.checkpoint == through && out.log_floor == checkpoint,
        !out.compacts ==> out.checkpoint == checkpoint && out.log_floor == log_floor,
))]
pub fn compaction_plan(
    through: u64,
    checkpoint: u64,
    log_floor: u64,
    compact_every: u64,
) -> CompactionPlan {
    if through - checkpoint >= compact_every {
        CompactionPlan {
            compacts: true,
            checkpoint: through,
            log_floor: checkpoint,
        }
    } else {
        CompactionPlan {
            compacts: false,
            checkpoint,
            log_floor,
        }
    }
}

/// Computes the next monotonic `refresh_by` deadline from `now`, `heartbeat_ms`, and optional prior deadline.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        now >= 0,
        heartbeat_ms >= 0,
    ensures
        (now as int + 2 * heartbeat_ms as int <= i64::MAX as int)
            ==> out as int >= now as int + 2 * heartbeat_ms as int,
        (now as int + 2 * heartbeat_ms as int > i64::MAX as int)
            ==> out == i64::MAX,
        match prior_refresh_by {
            Some(prior) => if prior < i64::MAX { out >= prior + 1 } else { out == i64::MAX },
            None => out >= 0,
        },
))]
pub fn next_refresh_deadline(now: i64, heartbeat_ms: i64, prior_refresh_by: Option<i64>) -> i64 {
    let double_hb = if heartbeat_ms > i64::MAX / 2 {
        i64::MAX
    } else {
        heartbeat_ms * 2
    };
    let base = if now > i64::MAX - double_hb {
        i64::MAX
    } else {
        now + double_hb
    };
    let floor = match prior_refresh_by {
        Some(prior) => if prior < i64::MAX { prior + 1 } else { i64::MAX },
        None => 0,
    };
    if base >= floor { base } else { floor }
}

/// Computes the parent slot index in the membership gossip tree, or `None` for root refreshers.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        refreshers > 0,
        fanout > 0,
    ensures
        out is None <==> slot < refreshers,
        out matches Some(parent) ==> slot >= refreshers && parent == ((slot - refreshers) as int) / (fanout as int) && parent < slot,
))]
pub fn gossip_parent_slot(slot: usize, refreshers: usize, fanout: usize) -> Option<usize> {
    if slot < refreshers {
        None
    } else {
        let diff = slot - refreshers;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert((diff as int) / (fanout as int) < slot) by (nonlinear_arith)
                requires refreshers > 0, fanout > 0, slot >= refreshers, diff == slot - refreshers;
        }
        Some(diff / fanout)
    }
}
