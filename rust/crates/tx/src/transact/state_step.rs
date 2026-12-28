//! Pure verified state-transition and eligibility predicates carved from
//! `tx/src/transact/state.rs`.
//!
//! Covers plain & adapter order-rebind admission, rebind precondition gates, request matching,
//! entry deferral, index-read planning, rebase & witness advancement, and prepare/install gates.
//!
//! `verification/verus/w8_tx_steps` mounts this file and `rust/crates/tx` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: counted_row = RTDB.Writer.PlacedMove.rangeTime
pub open spec fn range_time_spec(fixed: Option<i64>, assigned: i64) -> i64 {
    match fixed { Some(time) => time, None => assigned }
}

// lean-link: counted_row = RTDB.Writer.PlacedMove.rangeFits
pub open spec fn range_fits_spec(count: u64, limit: u64) -> bool {
    count <= limit
}
}

/// A fixed valid time takes precedence over the time assigned to the decision.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == range_time_spec(fixed, assigned)))]
pub(crate) fn range_time(fixed: Option<i64>, assigned: i64) -> i64 {
    match fixed { None => assigned, Some(time) => time }
}

/// Both count guards and capacity constraints admit equality.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == range_fits_spec(count, limit)))]
pub(crate) fn range_fits(count: u64, limit: u64) -> bool {
    limit >= count
}

/// An explicit request for reads also defers a decision that did not expose a missing key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is None) <==> (count == 0 && !requested),
        out matches Some(keys) ==> keys == misses,
))]
pub(crate) fn retry_decision<T>(count: usize, requested: bool, misses: T) -> Option<T> {
    if count > 0 || requested { Some(misses) } else { None }
}

/// A trailing cut with no recorded timestamp takes the origin of the time domain.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        recorded is None ==> out == origin,
        recorded matches Some(time) ==> out == time,
))]
pub(crate) fn trailing_time<T>(recorded: Option<T>, origin: T) -> T {
    match recorded { Some(time) => time, None => origin }
}

/// Only the first frame uses the installed head.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        previous is None ==> out == installed,
        previous matches Some(head) ==> out == head,
))]
pub(crate) fn group_predecessor<'a, T>(previous: Option<&'a T>, installed: &'a T) -> &'a T {
    match previous { Some(head) => head, None => installed }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (at + 1 < count),
))]
pub(crate) fn has_successor(at: usize, count: usize) -> bool {
    at < count && count - at > 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if key_matches { Some(write) } else { None },
))]
pub(crate) fn bound_write<T>(key_matches: bool, write: T) -> Option<T> {
    if key_matches { Some(write) } else { None }
}

/// Whether an adapter submission carries no spans, EDEP, fences, work counter, or publication state.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (no_span && no_edep && no_fences && no_work && no_publication),
))]
pub fn plain_adapter_fences_and_pub(
    no_span: bool,
    no_edep: bool,
    no_fences: bool,
    no_work: bool,
    no_publication: bool,
) -> bool {
    no_span && no_edep && no_fences && no_work && no_publication
}

/// Whether an adapter submission carries no staged guards, witnesses, turn/ancestor state, or holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (no_staged_or_witnesses && no_turn_or_closed),
))]
pub fn plain_adapter_guards(
    no_staged_or_witnesses: bool,
    no_turn_or_closed: bool,
) -> bool {
    no_staged_or_witnesses && no_turn_or_closed
}

/// Whether two rebindable write requests agree on key, require, window, anchor, and admission digests.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (key_eq && require_eq && window_eq && anchor_eq && digest_eq),
))]
pub fn rebindable_header_matches(
    key_eq: bool,
    require_eq: bool,
    window_eq: bool,
    anchor_eq: bool,
    digest_eq: bool,
) -> bool {
    key_eq && require_eq && window_eq && anchor_eq && digest_eq
}

/// Whether two rebindable write requests both lack otherwise/catalog arms and have identical guards.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (otherwise_empty && catalog_empty && guards_eq && requires_eq),
))]
pub fn rebindable_arms_shape_matches(
    otherwise_empty: bool,
    catalog_empty: bool,
    guards_eq: bool,
    requires_eq: bool,
) -> bool {
    otherwise_empty && catalog_empty && guards_eq && requires_eq
}

/// Whether a plain single-table write satisfies all table and placement eligibility requirements for rebinding.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (
            sections_default
            && can_rebind_order
            && !registers_tables
            && !meta_placed
            && placement_home
            && def_plain
        ),
))]
pub fn plain_table_rebind_eligible(
    sections_default: bool,
    can_rebind_order: bool,
    registers_tables: bool,
    meta_placed: bool,
    placement_home: bool,
    def_plain: bool,
) -> bool {
    sections_default
        && can_rebind_order
        && !registers_tables
        && !meta_placed
        && placement_home
        && def_plain
}

/// A plain rebindable batch must be nonempty and match the transaction's effect count 1-to-1.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (batch_len >= 1 && batch_len == effects_len),
))]
pub fn plain_batch_len_valid(batch_len: usize, effects_len: usize) -> bool {
    batch_len >= 1 && batch_len == effects_len
}

/// Checks outer head and request envelope eligibility for adapter order rebinding.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!meta_placed && plain_adapter && anchor_home && window_default && request_plain),
))]
pub fn adapter_head_rebind_eligible(
    meta_placed: bool,
    plain_adapter: bool,
    anchor_home: bool,
    window_default: bool,
    request_plain: bool,
) -> bool {
    !meta_placed && plain_adapter && anchor_home && window_default && request_plain
}

/// Checks receipt eligibility for adapter order rebinding.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (outcome_then && !replayed && erasure_none && evidence_applied && no_reservation_or_cancelled),
))]
pub fn adapter_receipt_rebind_eligible(
    outcome_then: bool,
    replayed: bool,
    erasure_none: bool,
    evidence_applied: bool,
    no_reservation_or_cancelled: bool,
) -> bool {
    outcome_then && !replayed && erasure_none && evidence_applied && no_reservation_or_cancelled
}

/// Checks transaction metadata, owner sections, and staged write eligibility for adapter order rebinding.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (tx_plain && other_sections_default && write_plain),
))]
pub fn adapter_tx_write_rebind_eligible(
    tx_plain: bool,
    other_sections_default: bool,
    write_plain: bool,
) -> bool {
    tx_plain && other_sections_default && write_plain
}

/// Checks that a typed submit carries no fence lineage, erasure, interest edit, global, or sweep operations.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (no_fence_lineage && no_erases_or_interests && no_fence_or_global && no_sweeps_or_reclaims),
))]
pub fn adapter_submit_rebind_eligible(
    no_fence_lineage: bool,
    no_erases_or_interests: bool,
    no_fence_or_global: bool,
    no_sweeps_or_reclaims: bool,
) -> bool {
    no_fence_lineage && no_erases_or_interests && no_fence_or_global && no_sweeps_or_reclaims
}

/// Checks that a typed table definition is non-temporal, non-expiring, unplaced and unstaged.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!valid_time && !expires && !has_partition_by && staged_empty),
))]
pub fn adapter_table_def_rebind_eligible(
    valid_time: bool,
    expires: bool,
    has_partition_by: bool,
    staged_empty: bool,
) -> bool {
    !valid_time && !expires && !has_partition_by && staged_empty
}

/// Checks that the staged receipt ledger batch for an adapter rebind is a single home row without origin.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (placement_home && declared_empty && batch_len == 1 && !has_origin),
))]
pub fn adapter_ledger_batch_valid(
    placement_home: bool,
    declared_empty: bool,
    batch_len: usize,
    has_origin: bool,
) -> bool {
    placement_home && declared_empty && batch_len == 1 && !has_origin
}

/// When `RowAddresses` is admitted, its local slot count must equal the non-receipt row count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (has_local_slots && local_slots_len == expected_rows),
))]
pub fn adapter_row_addresses_valid(
    has_local_slots: bool,
    local_slots_len: usize,
    expected_rows: usize,
) -> bool {
    has_local_slots && local_slots_len == expected_rows
}

/// Precondition gate for plain order rebinding onto a new frame and predecessor cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (frame_pos > pred_pos && !meta_placed && witness_matches && db_matches && request_matches_tx),
))]
pub fn plain_rebind_preconditions_ok(
    frame_pos: u64,
    pred_pos: u64,
    meta_placed: bool,
    witness_matches: bool,
    db_matches: bool,
    request_matches_tx: bool,
) -> bool {
    frame_pos > pred_pos && !meta_placed && witness_matches && db_matches && request_matches_tx
}

/// A rebound cut's system time must not precede the snapshot cut's system time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (cut_time >= snapshot_time),
))]
pub fn rebind_cut_not_before_snapshot(cut_time: i64, snapshot_time: i64) -> bool {
    cut_time >= snapshot_time
}

/// A rebound transaction recording erasure requires a valid erase stamp at the new witness ceiling.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!records_erasure || stamp_ok),
))]
pub fn rebind_erasure_stamp_ok(records_erasure: bool, stamp_ok: bool) -> bool {
    !records_erasure || stamp_ok
}

/// Precondition gate for adapter order rebinding onto a new frame and predecessor cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!meta_placed && witness_matches && db_matches && has_adapter && request_matches_tx),
))]
pub fn adapter_rebind_preconditions_ok(
    meta_placed: bool,
    witness_matches: bool,
    db_matches: bool,
    has_adapter: bool,
    request_matches_tx: bool,
) -> bool {
    !meta_placed && witness_matches && db_matches && has_adapter && request_matches_tx
}

/// Every `Guard::Unchanged` basis must not exceed the predecessor cut position.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (since <= pred_pos),
))]
pub fn unchanged_since_in_range(since: u64, pred_pos: u64) -> bool {
    since <= pred_pos
}

/// Parallel adapter order rebinding requires an adapter rebindable with no unchanged-basis guards.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (is_adapter && unchanged_empty),
))]
pub fn parallel_adapter_rebind_eligible(is_adapter: bool, unchanged_empty: bool) -> bool {
    is_adapter && unchanged_empty
}

/// Whether a prepared append can defer building its history entry until commit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (metadata_empty && erasure_none && other_sections_default && owner_sections_ok),
))]
pub fn can_defer_entry_parts(
    metadata_empty: bool,
    erasure_none: bool,
    other_sections_default: bool,
    owner_sections_ok: bool,
) -> bool {
    metadata_empty && erasure_none && other_sections_default && owner_sections_ok
}

/// Whether `index_reads` must prefetch row histories for a written table.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (is_typed || has_sql_ordered || has_sql_maintained),
))]
pub fn index_reads_needs_table(
    is_typed: bool,
    has_sql_ordered: bool,
    has_sql_maintained: bool,
) -> bool {
    is_typed || has_sql_ordered || has_sql_maintained
}

/// Whether `index_reads` must prefetch the typed definitions registry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (typed_writes || erase_statistics),
))]
pub fn index_reads_needs_definitions(typed_writes: bool, erase_statistics: bool) -> bool {
    typed_writes || erase_statistics
}

/// Whether `index_reads` must prefetch router generation and model tables.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (typed_writes || erase_statistics || sql_vector_rows),
))]
pub fn index_reads_needs_routers(
    typed_writes: bool,
    erase_statistics: bool,
    sql_vector_rows: bool,
) -> bool {
    typed_writes || erase_statistics || sql_vector_rows
}

/// Whether `rebase` must preserve the higher `applied_version` from the prior head.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (head_applied < self_applied),
))]
pub fn rebase_needs_applied_version(head_applied: u64, self_applied: u64) -> bool {
    head_applied < self_applied
}

/// Whether a catalog erase taint at `at` was already folded by a root published at or after `at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (has_last_erase && last_erase >= at),
))]
pub fn erase_taint_already_folded(has_last_erase: bool, last_erase: u64, at: u64) -> bool {
    has_last_erase && last_erase >= at
}

/// Whether staged owner sections must be attached to `tx.appended`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (has_text_writes || has_text_erase || has_row_addresses),
))]
pub fn record_has_appended_sections(
    has_text_writes: bool,
    has_text_erase: bool,
    has_row_addresses: bool,
) -> bool {
    has_text_writes || has_text_erase || has_row_addresses
}

/// Whether a record communicates an erasure to the catalog and ledger.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (write_has_erases || effects_record_erasure),
))]
pub fn tells_an_erase_gate(write_has_erases: bool, effects_record_erasure: bool) -> bool {
    write_has_erases || effects_record_erasure
}
