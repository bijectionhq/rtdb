//! Pure, self-contained Verus-verified decision steps for `fold-core/src/erasure/mask.rs`.
//!
//! Kept free of `sha2`, `serde`, and crate-internal imports so both Cargo Verus and
//! `verification/verus/typed_fold_core_steps` mount this file directly.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a row's boundary list stays in `LineageErasures::boundaries` after filtering.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RowRetention {
    Keep,
    Drop,
}

/// How `LineageErasures::on_history` projects source marks into a receiving history.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ProjectionMode {
    BorrowAsIs,
    ClearProjected,
    BindForeign,
}

/// How `LineageErasures::read_through` updates an ancestor ledger's read cursor.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ReadThroughAction {
    Set(u64),
    Remove,
}

/// Whether a ledger boundary belongs to `issuer` strictly above `through`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (same_issuer && boundary_version > through),
))]
pub fn boundary_erased_above(same_issuer: bool, boundary_version: u64, through: u64) -> bool {
    same_issuer && boundary_version > through
}

/// Whether a row keeps an entry in `boundaries` once later boundaries are removed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Keep <==> kept_count > 0,
        out is Drop <==> kept_count == 0,
))]
pub fn row_boundary_retention(kept_count: usize) -> RowRetention {
    if kept_count > 0 {
        RowRetention::Keep
    } else {
        RowRetention::Drop
    }
}

/// Projection mode for `LineageErasures::on_history`: borrow unchanged when local and unprojected,
/// clear stale projection when local with an existing projection, or bind foreign boundaries.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is BorrowAsIs <==> (!has_foreign && !has_projected),
        out is ClearProjected <==> (!has_foreign && has_projected),
        out is BindForeign <==> has_foreign,
))]
pub fn history_projection_mode(has_foreign: bool, has_projected: bool) -> ProjectionMode {
    if has_foreign {
        ProjectionMode::BindForeign
    } else if has_projected {
        ProjectionMode::ClearProjected
    } else {
        ProjectionMode::BorrowAsIs
    }
}

/// Canonical `(present_flag, position)` header committed into `read_fingerprint` for `own_read_through`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        own_read_through is None ==> (out.0 == 0u8 && out.1 == 0u64),
        own_read_through matches Some(pos) ==> (out.0 == 1u8 && out.1 == pos),
))]
pub fn own_read_header(own_read_through: Option<u64>) -> (u8, u64) {
    match own_read_through {
        None => (0u8, 0u64),
        Some(pos) => (1u8, pos),
    }
}

/// Whether `read_fingerprint` appends the custody-edep domain section.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> custody_count > 0,
))]
pub fn custody_edep_section(custody_count: usize) -> bool {
    custody_count > 0
}

/// Joins two `ResolutionParts` values: adds entry counts saturating at `u64::MAX` and takes the earlier deadline.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        base_entries <= u64::MAX - more_entries ==> out.0 == base_entries + more_entries,
        base_entries > u64::MAX - more_entries ==> out.0 == u64::MAX,
        base_due <= more_due ==> out.1 == base_due,
        more_due < base_due ==> out.1 == more_due,
))]
pub fn resolution_parts_join(
    base_entries: u64,
    base_due: i64,
    more_entries: u64,
    more_due: i64,
) -> (u64, i64) {
    let entries = if base_entries <= u64::MAX - more_entries {
        base_entries + more_entries
    } else {
        u64::MAX
    };
    let due = if base_due <= more_due {
        base_due
    } else {
        more_due
    };
    (entries, due)
}

/// Whether newly supplied open runs reach strictly further than the currently held runs.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> held_through < candidate_through,
))]
pub fn open_runs_replaces(held_through: u64, candidate_through: u64) -> bool {
    held_through < candidate_through
}

/// Whether these masks hold the erase at `position` of `issuer`: either its entry was read,
/// or the issuer retired entries at or above `position`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (in_entries || match retired_through {
        Some(last) => position <= last,
        None => false,
    }),
))]
// lean-link: ledger_reach = RTDB.System.ReceiptFinish.covers
pub fn holds_erase_verdict(in_entries: bool, retired_through: Option<u64>, position: u64) -> bool {
    if in_entries {
        true
    } else {
        match retired_through {
            Some(through) => through >= position,
            None => false,
        }
    }
}

/// Whether an ancestor ledger folded through `applied_at` covers `required_version`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match applied_at {
        Some(last) => required_version <= last,
        None => false,
    },
))]
// lean-link: ledger_reach = RTDB.System.ReceiptFinish.covers
pub fn inherited_applied_covers(applied_at: Option<u64>, required_version: u64) -> bool {
    match applied_at {
        Some(at) => at >= required_version,
        None => false,
    }
}

/// Whether a missing-key page is explained by masks: it must span a single IID and be covered
/// by either a whole-row erase or a taken mark through its newest system time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (single_iid && (whole_covers || taken_covers)),
))]
pub fn missing_page_explained(single_iid: bool, whole_covers: bool, taken_covers: bool) -> bool {
    single_iid && (whole_covers || taken_covers)
}

/// Whether an erase named (or may have named) a row of `table`: either these masks hold
/// matching entries locally or an entry naming the table was left in the ledger.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (has_local_entry || has_left_out_entry),
))]
pub fn has_erased_rows_in_table(has_local_entry: bool, has_left_out_entry: bool) -> bool {
    has_local_entry || has_left_out_entry
}

/// Whether an erase in `rows_owed` stays owed (and kept in `family`) after merging resolutions.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> !is_resolved,
))]
pub fn family_owed_retained(is_resolved: bool) -> bool {
    !is_resolved
}

/// State update for `LineageErasures::read_through`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        newest matches Some(v) ==> (out matches ReadThroughAction::Set(p) && p == v),
        newest is None ==> out is Remove,
))]
pub fn read_through_action(newest: Option<u64>) -> ReadThroughAction {
    match newest {
        Some(pos) => ReadThroughAction::Set(pos),
        None => ReadThroughAction::Remove,
    }
}

/// Whether a left-out table entry matches a caller's optional table filter (`left_out`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (!has_filter || table_in_filter),
))]
pub fn left_out_table_selected(has_filter: bool, table_in_filter: bool) -> bool {
    !has_filter || table_in_filter
}

/// Whether a left-out entry stays left out after filling rows for an optional `tables` subset (`with_left_rows`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (has_filter && !table_in_filter),
))]
pub fn left_out_retained_after_fill(has_filter: bool, table_in_filter: bool) -> bool {
    has_filter && !table_in_filter
}

/// Whether `LineageErasures` holds no masks, no closed units, and no left-out ledger rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (all_tables_empty && !has_closed_units && left_out_empty),
))]
pub fn mask_is_empty(all_tables_empty: bool, has_closed_units: bool, left_out_empty: bool) -> bool {
    all_tables_empty && !has_closed_units && left_out_empty
}

/// Whether an exact source version lies within the common version prefix `through`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> mark_version <= through,
))]
pub fn source_prefix_covers(mark_version: u64, through: u64) -> bool {
    mark_version <= through
}

/// Whether an exact version erase admitted at `admitted_version` could have removed a version
/// written at `source_version` that existed at `cut`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (source_version <= cut && admitted_version > cut),
))]
pub fn erased_since_exact(source_version: u64, admitted_version: u64, cut: u64) -> bool {
    source_version <= cut && admitted_version > cut
}
