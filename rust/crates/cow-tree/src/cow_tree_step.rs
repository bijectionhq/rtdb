//! Pure Verus-verified page sizing, workspace budgeting, key-range framing, diff cursor, and
//! reachability decisions for `cow-tree/src/lib.rs`.
//!
//! `verification/verus/w11_awmhc_steps` mounts this file and `rust/crates/cow-tree` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Key-range mode resolved by `Keys::of`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeysRangeMode {
    Empty,
    FromStart,
    Bounded,
}

/// Abstract classification of one side's front item in `diff`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DiffFrontKind {
    Empty,
    Page,
    Row,
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RowAction {
    EmitRemoved,
    EmitInserted,
    CompareRows,
}

/// One step of the lock-step tree diff loop in `diff`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DiffAction {
    Done,
    Rows(RowAction),
    SkipShared,
    Expand,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn sat_add_usize(a: usize, b: usize) -> usize {
    if a as int + b as int > usize::MAX as int { usize::MAX } else { (a as int + b as int) as usize }
}

pub open spec fn sat_mul_usize(a: usize, b: usize) -> usize {
    if a as int * b as int > usize::MAX as int { usize::MAX } else { (a as int * b as int) as usize }
}

} // verus!

/// Memory reservation in bytes charged when loading a referenced page of `root_length` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == sat_add_usize(sat_mul_usize(root_length, 4usize), 4096usize),
        out >= 4096usize,
))]
pub fn load_reserve_bytes(root_length: usize) -> usize {
    root_length.saturating_mul(4).saturating_add(4096)
}

/// Memory reservation in bytes charged when encoding and publishing a page of `estimated` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == sat_add_usize(sat_mul_usize(estimated, 3usize), 4096usize),
        out >= 4096usize,
))]
pub fn write_reserve_bytes(estimated: usize) -> usize {
    estimated.saturating_mul(3).saturating_add(4096)
}

/// Whether an estimated encoded page size stays within `max_page_bytes`.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == ((estimated as u64) <= max_page_bytes),
))]
pub fn page_within_limit(estimated: usize, max_page_bytes: u64) -> bool {
    (estimated as u64) <= max_page_bytes
}

/// Estimated encoded size contribution of a single leaf row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == sat_add_usize(sat_add_usize(key_len, value_len), 32usize),
        out >= 32usize,
))]
pub fn leaf_row_estimate(key_len: usize, value_len: usize) -> usize {
    key_len.saturating_add(value_len).saturating_add(32)
}

/// Estimated encoded size contribution of a single branch edge.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == sat_add_usize(sat_add_usize(sat_add_usize(first_len, last_len), summary_len), 80usize),
        out >= 80usize,
))]
pub fn branch_edge_estimate(first_len: usize, last_len: usize, summary_len: usize) -> usize {
    first_len
        .saturating_add(last_len)
        .saturating_add(summary_len)
        .saturating_add(80)
}

/// Accumulates one edit's workspace memory estimate in `apply`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == sat_add_usize(sat_add_usize(sat_add_usize(acc, 128usize), key_len), value_len),
        out >= acc,
))]
pub fn edit_workspace_step(acc: usize, key_len: usize, value_len: usize) -> usize {
    acc.saturating_add(128)
        .saturating_add(key_len)
        .saturating_add(value_len)
}

/// Doubles the accumulated edit workspace estimate to cover rewrite scratch space.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == sat_mul_usize(acc, 2usize),
        out >= acc,
))]
pub fn edit_workspace_total(acc: usize) -> usize {
    acc.saturating_mul(2)
}

/// Level of an edge run as seen by `split_step::Shape`: `first_height + 1`, or `1` when empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out as int == if has_first { (first_height as int) + 1 } else { 1int },
        out >= 1usize,
))]
pub fn edge_run_level(has_first: bool, first_height: u8) -> usize {
    if has_first {
        (first_height as usize) + 1
    } else {
        1
    }
}

/// Whether a branch child in `rewrite` can be copied untouched without reading or rewriting it.
#[cfg_attr(verus_keep_ghost, verus_spec(skip =>
    ensures
        skip == (touching_empty && !has_carry),
))]
pub fn should_skip_child(touching_empty: bool, has_carry: bool) -> bool {
    touching_empty && !has_carry
}

/// Memory charge extension when pushing a scanned row into `Rows`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == sat_add_usize(key_cap, value_cap),
        out >= key_cap && out >= value_cap,
))]
pub fn row_capacity_charge(key_cap: usize, value_cap: usize) -> usize {
    key_cap.saturating_add(value_cap)
}

/// Classifies a byte key range `start..end` for `Keys::of`: an empty `end` is open-ended.
#[cfg_attr(verus_keep_ghost, verus_spec(mode =>
    ensures
        mode is FromStart <==> end_empty,
        mode is Bounded <==> (!end_empty && start_lt_end),
        mode is Empty <==> (!end_empty && !start_lt_end),
))]
pub fn keys_range_mode(end_empty: bool, start_lt_end: bool) -> KeysRangeMode {
    if end_empty {
        KeysRangeMode::FromStart
    } else if start_lt_end {
        KeysRangeMode::Bounded
    } else {
        KeysRangeMode::Empty
    }
}

/// Decides the next step of the two-cursor tree diff loop from the front items of `base` and `head`.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        action is Done <==> (base_kind is Empty && head_kind is Empty),
        action == DiffAction::Rows(RowAction::EmitRemoved) <==> (base_kind is Row && (head_kind is Empty || head_after_base)),
        action == DiffAction::Rows(RowAction::EmitInserted) <==> (
            !(base_kind is Row && (head_kind is Empty || head_after_base))
            && head_kind is Row && (base_kind is Empty || base_after_head)
        ),
        action == DiffAction::Rows(RowAction::CompareRows) <==> (
            base_kind is Row && head_kind is Row && !head_after_base && !base_after_head
        ),
        action is SkipShared <==> (
            !(base_kind is Empty && head_kind is Empty)
            && !(base_kind is Row && (head_kind is Empty || head_after_base))
            && !(head_kind is Row && (base_kind is Empty || base_after_head))
            && !(base_kind is Row && head_kind is Row)
            && !(base_kind is Empty) && !(head_kind is Empty) && same_page
        ),
        action is Expand <==> (
            !(base_kind is Empty && head_kind is Empty)
            && !(base_kind is Row && (head_kind is Empty || head_after_base))
            && !(head_kind is Row && (base_kind is Empty || base_after_head))
            && !(base_kind is Row && head_kind is Row)
            && (base_kind is Empty || head_kind is Empty || !same_page)
        ),
))]
pub fn diff_step_action(
    base_kind: DiffFrontKind,
    head_kind: DiffFrontKind,
    head_after_base: bool,
    base_after_head: bool,
    same_page: bool,
) -> DiffAction {
    match (base_kind, head_kind) {
        (DiffFrontKind::Empty, DiffFrontKind::Empty) => DiffAction::Done,
        (DiffFrontKind::Row, DiffFrontKind::Empty) => DiffAction::Rows(RowAction::EmitRemoved),
        (DiffFrontKind::Row, _) if head_after_base => DiffAction::Rows(RowAction::EmitRemoved),
        (DiffFrontKind::Empty, DiffFrontKind::Row) => DiffAction::Rows(RowAction::EmitInserted),
        (_, DiffFrontKind::Row) if base_after_head => DiffAction::Rows(RowAction::EmitInserted),
        (DiffFrontKind::Row, DiffFrontKind::Row) => DiffAction::Rows(RowAction::CompareRows),
        (DiffFrontKind::Empty, _) | (_, DiffFrontKind::Empty) => DiffAction::Expand,
        (_, _) if same_page => DiffAction::SkipShared,
        (_, _) => DiffAction::Expand,
    }
}

/// Whether `base` expands before `head` when neither cursor can emit a row or skip a shared page.
#[cfg_attr(verus_keep_ghost, verus_spec(expand_base =>
    ensures
        (!base_is_page || !head_is_page) ==> (expand_base == base_is_page),
        (base_is_page && head_is_page && base_height > head_height) ==> expand_base,
        (base_is_page && head_is_page && base_height < head_height) ==> !expand_base,
        (base_is_page && head_is_page && base_height == head_height) ==> (expand_base == base_first_le_head),
))]
pub fn diff_expand_base_first(
    base_is_page: bool,
    head_is_page: bool,
    base_height: u8,
    head_height: u8,
    base_first_le_head: bool,
) -> bool {
    if !base_is_page || !head_is_page {
        base_is_page
    } else if base_height > head_height {
        true
    } else if base_height < head_height {
        false
    } else {
        base_first_le_head
    }
}

/// Whether two rows at the same key differ and therefore emit `Difference::Replaced`.
#[cfg_attr(verus_keep_ghost, verus_spec(replaced =>
    ensures
        replaced == !values_equal,
))]
pub fn diff_row_replaced(values_equal: bool) -> bool {
    !values_equal
}

/// Whether `unclosed_pages` must read and descend into a branch page.
#[cfg_attr(verus_keep_ghost, verus_spec(descend =>
    ensures
        descend == (!is_closed && is_new && height > 0u8),
))]
pub fn unclosed_page_descend(is_closed: bool, is_new: bool, height: u8) -> bool {
    !is_closed && is_new && height > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (pages > 1),
))]
pub(super) fn needs_parent(pages: usize) -> bool {
    pages > 1
}
