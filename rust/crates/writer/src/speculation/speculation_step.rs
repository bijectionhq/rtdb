//! Pure Verus-verified speculation head, prefetch, parallel-rebind, deadline, and acknowledgement
//! decisions for `writer/src/speculation.rs`.
//!
//! `verification/verus/w11_awmhc_steps` mounts this file and `rust/crates/writer` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Install a whole round into an empty accumulator, returning only rounds that still need merging.
#[cfg_attr(verus_keep_ghost, verus_spec(pending =>
    ensures
        empty ==> *final(keys) == more && pending.is_none(),
        !empty ==> *final(keys) == *old(keys) && pending == Some(more),
))]
pub(super) fn install_round<T>(empty: bool, keys: &mut T, more: T) -> Option<T> {
    if empty {
        *keys = more;
        None
    } else {
        Some(more)
    }
}

/// Clamps `max_in_flight` to at least 1 so a writer can always stage one transaction.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 1usize,
        requested == 0usize ==> out == 1usize,
        requested >= 1usize ==> out == requested,
))]
pub fn effective_max_in_flight(requested: usize) -> usize {
    if requested < 1 { 1 } else { requested }
}

/// Whether a `DecisionSnapshot`'s weak live token still points to the current generation.
#[cfg_attr(verus_keep_ghost, verus_spec(live =>
    ensures
        live == (strong_count != 0usize),
))]
pub fn snapshot_is_live(strong_count: usize) -> bool {
    strong_count != 0
}

/// Computes the speculative frame position immediately following `mark_position`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_none() <==> mark_position == u64::MAX,
        out matches Some(next) ==> next == mark_position + 1,
))]
pub fn prefetch_frame_position(mark_position: u64) -> Option<u64> {
    mark_position.checked_add(1)
}

/// Monotone census moment used during `DecisionSnapshot::prefetch`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= cut_time && out >= fold_moment,
        out == cut_time || out == fold_moment,
))]
pub fn prefetch_census_moment(cut_time: i64, fold_moment: i64) -> i64 {
    if cut_time >= fold_moment { cut_time } else { fold_moment }
}

/// Whether a reserved position strictly follows `decided_through`.
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid == (position > decided_through),
))]
pub fn require_after_decided_valid(position: u64, decided_through: u64) -> bool {
    position > decided_through
}

/// Whether `SpeculativeHead` has room below `max_in_flight` to stage another write.
#[cfg_attr(verus_keep_ghost, verus_spec(room =>
    ensures
        room == (in_flight < max_in_flight),
))]
pub fn append_room_available(in_flight: usize, max_in_flight: usize) -> bool {
    in_flight < max_in_flight
}

/// Whether a cached speculative prefix of length `prefix_len` (with lowest set bit `lowbit`) can be
/// extended to `current_len` without carrying.
#[cfg_attr(verus_keep_ghost, verus_spec(reusable =>
    ensures
        reusable == (prefix_len <= current_len && (current_len - prefix_len) < lowbit),
))]
pub fn speculative_prefix_fits(prefix_len: usize, current_len: usize, lowbit: usize) -> bool {
    prefix_len <= current_len && current_len - prefix_len < lowbit
}

/// Only an implicit upper bound supplied by the adapter can survive rebinding.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> (!effective_lower && !requested_lower && !requested_upper),
))]
pub(super) fn adapter_bounds_step(effective_lower: bool, requested_lower: bool, requested_upper: bool) -> bool {
    effective_lower || requested_lower || requested_upper
}

/// A parallel candidate must own a fresh identity across both the pipeline and this wave.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> (in_flight || in_wave),
    out is Some ==> out == Some(identity),
))]
pub(super) fn wave_identity_step<T>(in_flight: bool, in_wave: bool, identity: T) -> Option<T> {
    if in_flight || in_wave { None } else { Some(identity) }
}

/// First eligibility gate for `validate_preresolved_for_parallel` (eligibility, adapter, window, context, cut).
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (eligible && has_adapter && !has_window_bounds && !has_retry_horizon && context_matches && cut_matches),
))]
pub fn parallel_window_and_context_ok(
    eligible: bool,
    has_adapter: bool,
    has_window_bounds: bool,
    has_retry_horizon: bool,
    context_matches: bool,
    cut_matches: bool,
) -> bool {
    eligible && has_adapter && !has_window_bounds && !has_retry_horizon && context_matches && cut_matches
}

/// Second eligibility gate for `validate_preresolved_for_parallel` (placement, catalog, home, keys, room, erasure).
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (!placed && catalog_matches && all_home && all_keys_present && fits_room && !uses_erasure && !has_publication),
))]
pub fn parallel_placement_and_room_ok(
    placed: bool,
    catalog_matches: bool,
    all_home: bool,
    all_keys_present: bool,
    fits_room: bool,
    uses_erasure: bool,
    has_publication: bool,
) -> bool {
    !placed && catalog_matches && all_home && all_keys_present && fits_room && !uses_erasure && !has_publication
}

/// Whether `SpeculativeHead::read_head` reads the durable head instead of the speculative head.
#[cfg_attr(verus_keep_ghost, verus_spec(durable =>
    ensures
        durable == validates_only,
))]
pub fn read_head_uses_durable(validates_only: bool) -> bool {
    validates_only
}

/// Whether `set_lineage_erasures` replaces the mask and advances generation (when pointers differ).
#[cfg_attr(verus_keep_ghost, verus_spec(changed =>
    ensures
        changed == !same_ptr,
))]
pub fn lineage_erasures_changed(same_ptr: bool) -> bool {
    !same_ptr
}

/// Whether `settle_erased_staging` matches the newest in-flight entry's position.
#[cfg_attr(verus_keep_ghost, verus_spec(matches =>
    ensures
        matches == (has_back && back_position == position),
))]
pub fn settle_erased_position_matches(has_back: bool, back_position: u64, position: u64) -> bool {
    has_back && back_position == position
}

/// Whether `DecisionSnapshot::receipt_reads` short-circuits with an empty read set on an expired key.
#[cfg_attr(verus_keep_ghost, verus_spec(skip =>
    ensures
        skip == expired,
))]
pub fn receipt_reads_expired(expired: bool) -> bool {
    expired
}

/// Whether a `ResolverContext` matches the current write context, epoch, and durable policy bounds.
#[cfg_attr(verus_keep_ghost, verus_spec(matches =>
    ensures
        matches == (same_features && same_epoch && same_authority && same_visibility && same_retention && same_erasure_bound),
))]
pub fn resolver_context_matches(
    same_features: bool,
    same_epoch: bool,
    same_authority: bool,
    same_visibility: bool,
    same_retention: bool,
    same_erasure_bound: bool,
) -> bool {
    same_features && same_epoch && same_authority && same_visibility && same_retention && same_erasure_bound
}

/// An adapter can supply an upper time bound internally. Explicit request bounds still require a fresh decision.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !requested_lower && (if adapter { !effective_lower && !requested_upper } else { open_window }),
))]
pub fn rebind_window(adapter: bool, effective_lower: bool, open_window: bool, requested_lower: bool, requested_upper: bool) -> bool {
    if adapter { !adapter_bounds_step(effective_lower, requested_lower, requested_upper) } else { open_window && !requested_lower }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> context && at == mark && window))]
pub fn rebind_snapshot(context: bool, at: u64, mark: u64, window: bool) -> bool {
    context && window && at == mark
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> retained <= room))]
pub fn rebound_fits(retained: u64, room: u64) -> bool {
    retained <= room
}

/// Only a successful check within the staging budget releases the moved append and its footprint together.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match checked {
        Ok((bytes, candidate)) => out == if bytes <= room { Some(candidate) } else { None },
        Err(_) => out is None,
    },
))]
pub(super) fn checked_rebound_step<T, E>(checked: Result<(u64, T), E>, room: u64) -> Option<T> {
    match checked {
        Ok((bytes, candidate)) if rebound_fits(bytes, room) => Some(candidate),
        _ => None,
    }
}

/// A witness can change the predecessor metadata without changing the timed cut.
/// Release the original pending write only while every part of its decision still stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (same_generation && same_meta && same_basis && owns_receipt),
    out is Some ==> out == Some(pending),
))]
pub(super) fn stage_decision_step<T>(
    same_generation: bool, same_meta: bool, same_basis: bool, owns_receipt: bool, pending: T,
) -> Option<T> {
    if same_generation && same_meta && same_basis && owns_receipt { Some(pending) } else { None }
}
