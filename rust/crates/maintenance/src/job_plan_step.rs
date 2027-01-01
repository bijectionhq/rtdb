//! Pure Verus-verified job classification, ranking, eligibility, and window-selection steps
//! for `maintenance/src/job.rs`.
//!
//! `verification/verus/w11_awmhc_steps` mounts this file and `rust/crates/maintenance` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where the planner orders a job: the earlier rank runs first.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum JobRank {
    Erasure,
    /// A cap rewrite that goes before ordinary compaction (`DbHead::uncaps_first`): of a table whose accelerators stand
    /// aside until its last capped file is gone, or of unit index entries under a restore, which every erase by unit reads.
    RestoreIndexes,
    Compaction,
    Horizon,
    /// A rewrite of one quiet `rtdb$receipts` file whose earliest bounded retry horizon the folded witnessed bound
    /// reached, below ordinary compaction and horizon pruning and withheld when closed-unit removal is behind.
    ReceiptReclamation,
    /// A rewrite of one quiet file that holds rows from before the last drop of its table, once no retained read shows them,
    /// below ordinary compaction and withheld when closed-unit removal is behind.
    DroppedTable,
    /// A rewrite of one aged warm historical (`r<date>`) Arrow IPC file to graduate it to cold Parquet,
    /// below ordinary compaction, horizon pruning, and receipt reclamation, and withheld when closed-unit removal is behind.
    ColdGraduation,
    /// Any other cap rewrite.
    Materialize,
}

/// Whether a compaction job qualifies as a horizon rewrite.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (certifies_pruning || (has_horizon && !absorbs_erase && single_historical)),
))]
pub fn is_horizon_rewrite_rule(
    certifies_pruning: bool,
    has_horizon: bool,
    absorbs_erase: bool,
    single_historical: bool,
) -> bool {
    certifies_pruning || (has_horizon && !absorbs_erase && single_historical)
}

/// Whether a compaction job qualifies as a fork/restore cap rewrite.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!absorbs_erase && (
            (input_count == 1usize && single_capped)
            || (input_count != 1usize && any_capped && all_same_slot)
        )),
))]
pub fn is_cap_rewrite_rule(
    absorbs_erase: bool,
    input_count: usize,
    single_capped: bool,
    any_capped: bool,
    all_same_slot: bool,
) -> bool {
    if absorbs_erase {
        return false;
    }
    if input_count == 1 {
        single_capped
    } else {
        any_capped && all_same_slot
    }
}

/// Whether a compaction job qualifies as a quiet `rtdb$receipts` reclamation rewrite.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (
            is_receipts_table
            && has_retry_floor
            && !absorbs_erase
            && !has_purge
            && !has_horizon
            && !is_cap
            && single_above_l0
        ),
))]
pub fn is_receipt_reclamation_rule(
    is_receipts_table: bool,
    has_retry_floor: bool,
    absorbs_erase: bool,
    has_purge: bool,
    has_horizon: bool,
    is_cap: bool,
    single_above_l0: bool,
) -> bool {
    is_receipts_table
        && has_retry_floor
        && !absorbs_erase
        && !has_purge
        && !has_horizon
        && !is_cap
        && single_above_l0
}

/// Whether a compaction job qualifies as a dropped-table rewrite.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (
            has_dropped_below
            && !absorbs_erase
            && !has_purge
            && !has_horizon
            && !is_cap
            && single_above_l0
        ),
))]
pub fn is_drop_rewrite_rule(
    has_dropped_below: bool,
    absorbs_erase: bool,
    has_purge: bool,
    has_horizon: bool,
    is_cap: bool,
    single_above_l0: bool,
) -> bool {
    has_dropped_below
        && !absorbs_erase
        && !has_purge
        && !has_horizon
        && !is_cap
        && single_above_l0
}

/// Whether a compaction job qualifies as a warm-to-cold Parquet graduation rewrite.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (
            !absorbs_erase
            && !has_purge
            && !has_horizon
            && !certifies_pruning
            && !has_retry_floor
            && !is_cap
            && single_warm_historical
        ),
))]
pub fn is_cold_graduation_rule(
    absorbs_erase: bool,
    has_purge: bool,
    has_horizon: bool,
    certifies_pruning: bool,
    has_retry_floor: bool,
    is_cap: bool,
    single_warm_historical: bool,
) -> bool {
    !absorbs_erase
        && !has_purge
        && !has_horizon
        && !certifies_pruning
        && !has_retry_floor
        && !is_cap
        && single_warm_historical
}

/// Priority ordering among non-erasure compaction jobs.
#[cfg_attr(verus_keep_ghost, verus_spec(rank =>
    ensures
        rank is RestoreIndexes <==> (is_cap && uncaps_first),
        rank is Materialize <==> (is_cap && !uncaps_first),
        rank is Horizon <==> (!is_cap && is_horizon),
        rank is ReceiptReclamation <==> (!is_cap && !is_horizon && is_receipt),
        rank is DroppedTable <==> (!is_cap && !is_horizon && !is_receipt && is_drop),
        rank is ColdGraduation <==> (!is_cap && !is_horizon && !is_receipt && !is_drop && is_cold_grad),
        rank is Compaction <==> (!is_cap && !is_horizon && !is_receipt && !is_drop && !is_cold_grad),
))]
pub fn non_erasure_rank(
    is_cap: bool,
    uncaps_first: bool,
    is_horizon: bool,
    is_receipt: bool,
    is_drop: bool,
    is_cold_grad: bool,
) -> JobRank {
    if is_cap {
        if uncaps_first {
            JobRank::RestoreIndexes
        } else {
            JobRank::Materialize
        }
    } else if is_horizon {
        JobRank::Horizon
    } else if is_receipt {
        JobRank::ReceiptReclamation
    } else if is_drop {
        JobRank::DroppedTable
    } else if is_cold_grad {
        JobRank::ColdGraduation
    } else {
        JobRank::Compaction
    }
}

/// Whether a publication record can be a cap rewrite candidate before table lookup.
#[cfg_attr(verus_keep_ghost, verus_spec(eligible =>
    ensures
        eligible == (!inputs_empty && !has_tail && !absorbs_erase),
))]
pub fn cap_rewrite_eligible_publication(
    inputs_empty: bool,
    has_tail: bool,
    absorbs_erase: bool,
) -> bool {
    !inputs_empty && !has_tail && !absorbs_erase
}

/// Whether a catalog file is covered by an inherited fork cap or genesis fork edge.
#[cfg_attr(verus_keep_ghost, verus_spec(capped =>
    ensures
        capped == (has_inherited_cap || (has_fork_edge && admitted_version == 0u64)),
))]
pub fn file_is_inherited_capped(
    has_inherited_cap: bool,
    has_fork_edge: bool,
    admitted_version: u64,
) -> bool {
    has_inherited_cap || (has_fork_edge && admitted_version == 0)
}

/// Whether a head can cap any file: without a fork edge and without fork caps, no file is capped.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (has_fork_edge || has_fork_caps),
))]
pub(super) fn head_may_cap(has_fork_edge: bool, has_fork_caps: bool) -> bool {
    has_fork_edge || has_fork_caps
}

/// Whether the live files found account for every input named. A repeated name finds one file, so it leaves one short.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> found == named,
))]
pub(super) fn every_input_live(found: usize, named: usize) -> bool {
    found == named
}

/// Whether a table qualifies to attempt a full-table raised-floor pruning job.
#[cfg_attr(verus_keep_ghost, verus_spec(eligible =>
    ensures
        eligible == (has_pruning && pruned_below && !table_apart && !any_idle),
))]
pub fn table_pruning_eligible(
    has_pruning: bool,
    pruned_below: bool,
    table_apart: bool,
    any_idle: bool,
) -> bool {
    has_pruning && pruned_below && !table_apart && !any_idle
}

/// Whether a table's file set is non-empty and sufficiently witnessed for full-table pruning.
#[cfg_attr(verus_keep_ghost, verus_spec(eligible =>
    ensures
        eligible == (!files_empty && (!any_tainted || has_witness)),
))]
pub fn pruning_inputs_eligible(
    files_empty: bool,
    any_tainted: bool,
    has_witness: bool,
) -> bool {
    !files_empty && (!any_tainted || has_witness)
}

/// Whether a single-input job preserving recency on a capped file requires slot redating.
#[cfg_attr(verus_keep_ghost, verus_spec(needed =>
    ensures
        needed == (single_input && has_cap && preserve_recency),
))]
pub fn redate_slot_needed(
    single_input: bool,
    has_cap: bool,
    preserve_recency: bool,
) -> bool {
    single_input && has_cap && preserve_recency
}

/// A file is a member of a requested slot only if its trie key has the level and the partition that the catalog gives it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (key_level == file_level && same_part && requested),
))]
pub(super) fn in_requested_slot(key_level: i64, file_level: u32, same_part: bool, requested: bool) -> bool {
    key_level == file_level as i64 && same_part && requested
}

/// Epoch lower bound for a redated slot output: at least both the max input epoch and `base_version`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= max_slot_epoch && out >= base_version,
        out == max_slot_epoch || out == base_version,
))]
pub fn redate_output_epoch(max_slot_epoch: u64, base_version: u64) -> u64 {
    if max_slot_epoch >= base_version {
        max_slot_epoch
    } else {
        base_version
    }
}

/// Whether a current-level partition group has reached the 4-file split threshold.
#[cfg_attr(verus_keep_ghost, verus_spec(ready =>
    ensures
        ready == (group_len >= 4usize),
))]
pub fn split_group_ready(group_len: usize) -> bool {
    group_len >= 4
}

/// Checked next compaction level when splitting a current-level group.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_none() <==> level == u32::MAX,
        out matches Some(next) ==> next == level + 1,
))]
pub fn next_compaction_level(level: u32) -> Option<u32> {
    level.checked_add(1)
}

/// Whether historical 4-file consolidation may run on the table's files.
#[cfg_attr(verus_keep_ghost, verus_spec(eligible =>
    ensures
        eligible == (jobs_empty && filtered_len == total_len && hist_at_least_four),
))]
pub fn historical_consolidation_eligible(
    jobs_empty: bool,
    filtered_len: usize,
    total_len: usize,
    hist_at_least_four: bool,
) -> bool {
    jobs_empty && filtered_len == total_len && hist_at_least_four
}

/// Nominated raw window ordinal for historical consolidation, preserving turn-0 cost winner.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_none() <==> file_count < 4usize,
        out matches Some(nom) ==> (
            file_count >= 4usize
            && nom == turn % ((file_count - 2) as u64)
            && nom < (file_count - 2) as u64
        ),
))]
pub fn historical_window_nominated(turn: u64, file_count: usize) -> Option<u64> {
    if file_count < 4 {
        return None;
    }
    let modulus = (file_count - 2) as u64;
    Some(turn % modulus)
}

/// Whether a file's earliest version lies strictly below a dropped-table version threshold.
#[cfg_attr(verus_keep_ghost, verus_spec(before =>
    ensures
        before == (first_version < below_version),
))]
pub fn before_drop_file(first_version: u64, below_version: u64) -> bool {
    first_version < below_version
}

/// Whether a catalog file is a warm historical file carrying a `run_index` eligible for cold graduation checks.
#[cfg_attr(verus_keep_ghost, verus_spec(cand =>
    ensures
        cand == (is_historical && has_run_index),
))]
pub fn cold_graduation_candidate(is_historical: bool, has_run_index: bool) -> bool {
    is_historical && has_run_index
}

/// Closed units can mask rows even without a table-specific erase.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (named || inherited || closed_units),
))]
pub(super) fn index_mask_applies(named: bool, inherited: bool, closed_units: bool) -> bool {
    named || inherited || closed_units
}

/// Use the latest known erase, falling back to the first admission only when both marks are absent.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        indexed matches Some(i) ==> out >= i,
        own matches Some(o) ==> out >= o,
        (indexed is None && own is None) ==> out == 1,
        (indexed is Some || own is Some) ==> (indexed == Some(out) || own == Some(out)),
))]
pub(super) fn index_cleanup_version(indexed: Option<u64>, own: Option<u64>) -> u64 {
    match (indexed, own) {
        (Some(i), Some(o)) => if i >= o { i } else { o },
        (Some(i), None) => i,
        (None, Some(o)) => o,
        (None, None) => 1,
    }
}

/// A rewrite admitted at the cleanup version is already clean.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (admitted < clean_through),
))]
pub(super) fn index_cleanup_due(admitted: u64, clean_through: u64) -> bool {
    admitted < clean_through
}

/// Only a tainted input carries the table's erase witness into its cleanup job.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if tainted { witness } else { None }),
))]
pub(super) fn index_cleanup_witness(tainted: bool, witness: Option<u64>) -> Option<u64> {
    if tainted { witness } else { None }
}

/// A lone historical file above level 0 that has a date and a warm run index is a warm run.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (historical && level != 0 && dated && indexed),
))]
pub(super) fn is_warm_run(historical: bool, level: u32, dated: bool, indexed: bool) -> bool {
    historical && level >= 1 && dated && indexed
}

/// A raised floor asks for a complete rewrite until one was recorded that pruned the table as far.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        floor is None ==> !out,
        floor matches Some(f) ==> (out <==> (pruned matches Some(p) ==> p < f)),
))]
pub(super) fn raised_floor_unmet(floor: Option<i64>, pruned: Option<i64>) -> bool {
    match (floor, pruned) {
        (None, _) => false,
        (Some(_), None) => true,
        (Some(f), Some(p)) => p < f,
    }
}

/// A held file is tried again when it is due and, if it is tainted, only under a mask.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (due && (tainted ==> masked)),
))]
pub(super) fn trial_due(due: bool, tainted: bool, masked: bool) -> bool {
    due && (masked || !tainted)
}

/// A file of a table whose files are refused together leaves level 0 alone, and never an idle one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (level_zero && !idle && (tainted ==> masked)),
))]
pub(super) fn rolls_up_alone(level_zero: bool, idle: bool, tainted: bool, masked: bool) -> bool {
    level_zero && !idle && (masked || !tainted)
}

/// The position that a roll-up writes: level 1 without a partition.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (level == 1 && whole_table),
))]
pub(super) fn at_roll_up_root(level: u32, whole_table: bool) -> bool {
    level == 1 && whole_table
}

/// An ordinary roll-up begins with the level-0 files that are not withheld.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (level_zero && !withheld),
))]
pub(super) fn rolls_up(level_zero: bool, withheld: bool) -> bool {
    level_zero && !withheld
}

/// An ordinary roll-up also takes the current files at the position that it writes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (current && level == 1 && whole_table && !withheld),
))]
pub(super) fn joins_roll_up(current: bool, level: u32, whole_table: bool, withheld: bool) -> bool {
    current && at_roll_up_root(level, whole_table) && !withheld
}

/// Historical neighbours become one file only without a withheld or capped one, and only beside each other.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (historical && beside && !withheld && !capped),
))]
pub(super) fn joins_window(historical: bool, withheld: bool, capped: bool, beside: bool) -> bool {
    historical && !withheld && beside && !capped
}
