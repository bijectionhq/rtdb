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
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (match (rank, node) {
        (Some(id), Some(peer)) => if !draining && serves { Some((id, peer)) } else { None },
        (None, _) | (_, None) => None,
    }),
))]
pub(crate) fn cache_pair<T>(draining: bool, serves: bool, rank: Option<T>, node: Option<T>) -> Option<(T, T)> {
    if !cache_peer_eligible(draining, serves) { return None; }
    match (rank, node) {
        (Some(id), Some(peer)) => Some((id, peer)),
        (None, _) | (_, None) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (candidate && !same_reader),
))]
pub(crate) fn fallback_peer(same_reader: bool, candidate: bool) -> bool {
    !same_reader && candidate
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (worker && address && node),
))]
pub(crate) fn worker_route(worker: bool, address: bool, node: bool) -> bool {
    worker && address && node
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= refresh, out <= expires, out == expires || out == refresh,
))]
pub(crate) fn worker_deadline(refresh: i64, expires: i64) -> i64 {
    if expires < refresh { expires } else { refresh }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (same_key && !same_address),
))]
pub(crate) fn reopen_address(same_key: bool, same_address: bool) -> bool {
    same_key && !same_address
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (match read { Some(Ok(value)) => Some(value), Some(Err(_)) | None => None }),
))]
pub(crate) fn settled_read<T, E>(read: Option<Result<T, E>>) -> Option<T> {
    match read { Some(Ok(value)) => Some(value), Some(Err(_)) | None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !expired ==> call_requires(clock, ()),
    ensures
        expired ==> !out,
        !expired ==> exists|now: i64| #[trigger] call_ensures(clock, (), now) && out == (now < valid_before),
))]
pub(crate) fn usable_advertisement(expired: bool, clock: impl FnOnce() -> i64, valid_before: i64) -> bool {
    if expired { return false; }
    let now = clock();
    #[cfg(verus_keep_ghost)]
    proof! { assert(call_ensures(clock, (), now)); }
    now < valid_before
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(crate) enum RoleEntry<N, R> {
    Node(N),
    Worker(R),
    Follower(N),
    Reader(R),
    Control,
}

#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    final(nodes)@ == (match entry { RoleEntry::Node(x) => old(nodes)@.push(x), _ => old(nodes)@ }),
    final(workers)@ == (match entry { RoleEntry::Worker(x) => old(workers)@.push(x), _ => old(workers)@ }),
    final(followers)@ == (match entry { RoleEntry::Follower(x) => old(followers)@.push(x), _ => old(followers)@ }),
    final(readers)@ == (match entry { RoleEntry::Reader(x) => old(readers)@.push(x), _ => old(readers)@ }),
))]
pub(crate) fn push_role<N, R>(
    entry: RoleEntry<N, R>, nodes: &mut Vec<N>, workers: &mut Vec<R>, followers: &mut Vec<N>, readers: &mut Vec<R>,
) {
    match entry {
        RoleEntry::Node(value) => nodes.push(value),
        RoleEntry::Worker(value) => workers.push(value),
        RoleEntry::Follower(value) => followers.push(value),
        RoleEntry::Reader(value) => readers.push(value),
        RoleEntry::Control => {}
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (held == expected && match install { Some(allowed) => allowed, None => held is Some }),
))]
pub(crate) fn replace_view(held: Option<u64>, expected: Option<u64>, install: Option<bool>) -> bool {
    if !replace_matches_expected(held, expected) { return false; }
    match install { Some(allowed) => allowed, None => held.is_some() }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (match held { Some(current) => current < version, None => true }),
))]
pub(crate) fn summary_advances(held: Option<u64>, version: u64) -> bool {
    match held { Some(current) => version > current, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is RefreshThenRecover <==> !draining && (view is None || view == Some((false, false)) || view == Some((false, true))),
    out is RefreshAndCheckPublish <==> !draining && view == Some((true, true)),
    out is Follow <==> draining || view == Some((true, false)),
))]
pub(crate) fn refresh_tick(draining: bool, view: Option<(bool, bool)>) -> RefreshAction {
    match view {
        Some((fresh, refresher)) => refresh_role_action(draining, fresh, refresher),
        None => refresh_role_action(draining, false, false),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Some(false) <==> view == Some((true, false)),
    out == Some(true) <==> view is None || view == Some((false, false)),
    out is None <==> view == Some((true, true)) || view == Some((false, true)),
))]
pub(crate) fn publication(view: Option<(bool, bool)>) -> Option<bool> {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(view is None || view == Some((true, true)) || view == Some((true, false))
            || view == Some((false, true)) || view == Some((false, false)));
    }
    match view {
        Some((_, true)) => None,
        Some((true, false)) => Some(false),
        Some((false, false)) | None => Some(true),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match prior {
        None => out == (1, 0, 0),
        Some((version, checkpoint, floor)) => out.1 == checkpoint && out.2 == floor
            && (if version == u64::MAX { out.0 == version } else { out.0 == version + 1 }),
    },
))]
pub(crate) fn summary_base(prior: Option<(u64, u64, u64)>) -> (u64, u64, u64) {
    match prior {
        None => (1, 0, 0),
        Some((version, checkpoint, floor)) => {
            let next = if version == u64::MAX { version } else { version + 1 };
            (next, checkpoint, floor)
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires known ==> call_requires(incomplete, ()),
    ensures !known ==> out, known ==> call_ensures(incomplete, (), out),
))]
pub(crate) fn discover_pool(known: bool, incomplete: impl FnOnce() -> bool) -> bool {
    if known { incomplete() } else { true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires changes > 0 ==> through < u64::MAX,
    ensures out == (if changes == 0 { None } else { Some((through + 1) as u64) }),
))]
pub(crate) fn delta_needed(changes: usize, through: u64) -> Option<u64> {
    if changes == 0 { None } else { Some(through + 1) }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(crate) enum Progress<T, E> { Install(T), Current, Retry(E) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (match result {
        Ok(Some(view)) => Progress::Install(view),
        Ok(None) => Progress::Current,
        Err(error) => Progress::Retry(error),
    }),
))]
pub(crate) fn follow_progress<T, E>(result: Result<Option<T>, E>) -> Progress<T, E> {
    match result {
        Ok(Some(view)) => Progress::Install(view),
        Ok(None) => Progress::Current,
        Err(error) => Progress::Retry(error),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires index < len, start <= len,
    ensures out < len, out == (if index >= start { index - start } else { len - start + index }),
))]
pub(crate) fn gossip_slot(index: usize, start: usize, len: usize) -> usize {
    if index >= start { index - start } else { (len - start) + index }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires slot < len, start <= len,
    ensures out < len, out == (if start + slot < len { start + slot } else { start + slot - len }),
))]
pub(crate) fn gossip_index(slot: usize, start: usize, len: usize) -> usize {
    let tail = len - start;
    if slot < tail { start + slot } else { slot - tail }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gossip_slots_round_trip_at_every_ring_boundary() {
        for start in 0..=7 {
            for index in 0..7 {
                let slot = gossip_slot(index, start, 7);
                assert_eq!(slot, (index + 7 - start) % 7);
                assert_eq!(gossip_index(slot, start, 7), index);
            }
        }
    }

    #[test]
    fn expired_budget_does_not_read_the_lease_clock() {
        let mut read = false;
        assert!(!usable_advertisement(true, || { read = true; 1 }, 2));
        assert!(!read);
        assert!(!usable_advertisement(false, || 2, 2));
        assert!(usable_advertisement(false, || 1, 2));
    }

    #[test]
    fn replacement_distinguishes_absent_removal_from_first_install() {
        assert!(!replace_view(None, None, None));
        assert!(replace_view(None, None, Some(true)));
        assert!(!replace_view(Some(3), Some(2), Some(true)));
        assert!(!replace_view(Some(3), Some(3), Some(false)));
        assert!(replace_view(Some(3), Some(3), None));
    }

    #[test]
    fn gossip_retries_only_failed_exchanges() {
        assert!(matches!(follow_progress::<u64, u8>(Err(9)), Progress::Retry(9)));
        assert!(matches!(follow_progress::<u64, u8>(Ok(None)), Progress::Current));
        assert!(matches!(follow_progress::<u64, u8>(Ok(Some(3))), Progress::Install(3)));
    }
}
