//! Pure flush cut eligibility, table/cut standing, publication, retention and segment-sweep gating decisions.
//!
//! `verification/verus/writer_pipeline_steps` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the live index holds any rows or batch times waiting to flush.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == !(last_writes_empty && batch_times_empty),
))]
pub(super) fn has_live_work(last_writes_empty: bool, batch_times_empty: bool) -> bool {
    !(last_writes_empty && batch_times_empty)
}

/// Whether a flush cut is due now given live work, trigger, policy, bytes pressure, or fault injection.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (has_live && (is_park || policy_due || bytes_due || forced)),
))]
pub(super) fn flush_due_now(
    has_live: bool, is_park: bool, policy_due: bool, bytes_due: bool, forced: bool,
) -> bool {
    has_live && (is_park || policy_due || bytes_due || forced)
}

/// Whether a pending cut in the committed prefix matches a root basis's frontier and metadata.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (cut_through == basis_frontier && same_meta),
))]
pub(super) fn pending_tip_matches(cut_through: u64, basis_frontier: u64, same_meta: bool) -> bool {
    cut_through == basis_frontier && same_meta
}

/// Whether a derived publication depends on exact ordered sections rather than catalog pages alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (has_backfill || has_file_retirement || has_index_objects),
))]
pub(super) fn needs_ordered_sections(
    has_backfill: bool, has_file_retirement: bool, has_index_objects: bool,
) -> bool {
    has_backfill || has_file_retirement || has_index_objects
}

/// Whether an erase-absorbing rewrite is missing its absorbed sketches on the resident catalog.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (absorbs_erase_rewrite && !has_absorbed_sketches),
))]
pub(super) fn lacks_absorbed_sketches(absorbs_erase_rewrite: bool, has_absorbed_sketches: bool) -> bool {
    absorbs_erase_rewrite && !has_absorbed_sketches
}

/// Whether the writer publishes an eager catalog-only root after a derived publication applies.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (is_applied && writer_owned && !skip_buggify),
))]
pub(super) fn should_eager_catalog_publish(is_applied: bool, writer_owned: bool, skip_buggify: bool) -> bool {
    is_applied && writer_owned && !skip_buggify
}

/// Whether a prepared cut's basis, catalog, and erase ledger are all still unmoved at commit time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (stands && basis_matches && erasure_current),
))]
pub(super) fn commit_cut_unmoved(stands: bool, basis_matches: bool, erasure_current: bool) -> bool {
    stands && basis_matches && erasure_current
}

/// Whether the root's erase ledger mark matches and no sketch drops are pending.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (mark_matches && sketch_drops_empty),
))]
pub(super) fn root_erasure_is_current(mark_matches: bool, sketch_drops_empty: bool) -> bool {
    mark_matches && sketch_drops_empty
}

/// Whether a segment-drop pass has work to run (a drop target, extra outstanding retirements, or a purged barrier).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (has_through || has_extra_outstanding || check_purged_barrier),
))]
pub(super) fn drop_pass_needed(
    has_through: bool, has_extra_outstanding: bool, check_purged_barrier: bool,
) -> bool {
    has_through || has_extra_outstanding || check_purged_barrier
}

/// Whether the seated writer still holds authority to advance a residual key sweep.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (same_epoch && same_segment && matches_observed),
))]
pub(super) fn sweep_seat_valid(same_epoch: bool, same_segment: bool, matches_observed: bool) -> bool {
    same_epoch && same_segment && matches_observed
}

/// Whether the observed head, drop limit, root register, and checkpoint still match a residual sweep's scope.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (same_head_version && same_drop_limit && same_register && checkpoint_verified),
))]
pub(super) fn sweep_scope_valid(
    same_head_version: bool, same_drop_limit: bool, same_register: bool, checkpoint_verified: bool,
) -> bool {
    same_head_version && same_drop_limit && same_register && checkpoint_verified
}

/// Whether a collection due report is still authorized under the same unfenced epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (same_epoch && head_matches_epoch && !fence_seen),
))]
pub(super) fn collection_report_still_current(
    same_epoch: bool, head_matches_epoch: bool, fence_seen: bool,
) -> bool {
    same_epoch && head_matches_epoch && !fence_seen
}

/// The version claimed by a head-projected publication: `head_version` when settled, else `0`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    settled ==> out == head_version,
    !settled ==> out == 0,
))]
pub(super) fn projected_head_version(settled: bool, head_version: u64) -> u64 {
    if settled { head_version } else { 0 }
}

/// Whether a root's chain target lies at or below the applied head.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (target <= head)))]
pub(super) fn chain_target_within_head(target: u64, head: u64) -> bool {
    target <= head
}

/// Whether retention preparation trims interest cuts below `retained_version`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (has_index && retained_version != 0 && !has_pending_append),
))]
pub(super) fn needs_deadline_trim(has_index: bool, retained_version: u64, has_pending_append: bool) -> bool {
    has_index && retained_version != 0 && !has_pending_append
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (position && tip && metadata),
))]
pub(super) fn same_table_cut(position: bool, tip: bool, metadata: bool) -> bool {
    position && tip && metadata
}

/// A permanent journal failure takes priority only when this sweep also failed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        sweep is Ok ==> out == Ok(()),
        sweep is Err ==> out == match permanent { Some(error) => Err(error), None => sweep },
))]
pub(super) fn sweep_result<E>(permanent: Option<E>, sweep: Result<(), E>) -> Result<(), E> {
    match (permanent, sweep) {
        (Some(error), Err(_)) => Err(error),
        (_, result) => result,
    }
}

/// A prepared retirement is local to both the observed segment and the published root.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (same_segment && same_root),
))]
pub(super) fn sweep_evidence_matches(same_segment: bool, same_root: bool) -> bool {
    same_segment && same_root
}
