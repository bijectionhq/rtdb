//! Which queries leave the base rows alone, which columns a late read decodes, and when a fetched row moves.
//!
//! `verification/verus/w30_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether an ordered index may answer a query at all. Its places are `closed`, a cursor inside a section belongs to rows, and it
/// has no `staged` row and no `unit`, from a table that is not `hidden`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> closed && (resumed ==> rows) && !staged && !unit && !hidden,
))]
pub(super) fn may_cover(closed: bool, resumed: bool, rows: bool, staged: bool, unit: bool, hidden: bool) -> bool {
    closed && (!resumed || rows) && !(staged || unit || hidden)
}

/// Whether a query that no index `handled` is walked as primary columns.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !handled && preferred && !resumed && !hidden))]
pub(super) fn walks_columns(handled: bool, preferred: bool, resumed: bool, hidden: bool) -> bool {
    preferred && !(handled || resumed || hidden)
}

/// Whether a read counts what it prunes: an operator watches it, or the caller asked.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !observed && !asked))]
pub(super) fn is_counted(observed: bool, asked: bool) -> bool {
    observed || asked
}

/// Whether the sought ranges decide each entry, so that none is decoded to test it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> in_ranges && (valid_time ==> every_time)))]
pub(super) fn ranges_decide(in_ranges: bool, valid_time: bool, every_time: bool) -> bool {
    in_ranges && (!valid_time || every_time)
}

/// Whether a late read decodes a column of the base row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> !projected && !output && !residual && !filtered && !indexed,
))]
pub(super) fn needs_column(projected: bool, output: bool, residual: bool, filtered: bool, indexed: bool) -> bool {
    projected || output || residual || filtered || indexed
}

/// Whether a projection leaves a decoded column as it is. A column that was not `needed` was never decoded.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (needed ==> kept)))]
pub(super) fn leaves_column(needed: bool, kept: bool) -> bool {
    !needed || kept
}

/// The sections that a receipt reports, which is one if an entry was admitted.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        entries == 0 ==> out == 0,
        entries > 0 ==> out == 1,
))]
pub(super) fn told_sections(entries: u64) -> u64 {
    if entries > 0 { 1 } else { 0 }
}

/// The candidates that still read a fetched history, with one more.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        uses < u32::MAX ==> out == uses + 1,
        uses == u32::MAX ==> out == uses,
))]
pub(super) fn one_more_use(uses: u32) -> u32 {
    if uses < u32::MAX { uses + 1 } else { uses }
}

/// The candidates that still read a fetched history, after one of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        uses > 0 ==> out == uses - 1,
        uses == 0 ==> out == 0,
))]
pub(super) fn one_less_use(uses: u32) -> u32 {
    if uses > 0 { uses - 1 } else { 0 }
}

/// Whether nothing reads a fetched history any more, so that its rows move into the answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> left == 0))]
pub(super) fn may_move(left: u32) -> bool {
    left == 0
}

/// Whether a version takes the value that the definition gives to rows written before the column.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> backfilled && predates))]
pub(super) fn reads_backfill(backfilled: bool, predates: bool) -> bool {
    backfilled && predates
}

/// Whether the stored buffers of a column are those of the wire: no version takes a backfill, and the type is stored `plain`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !backfilled && plain))]
pub(super) fn may_share_buffers(backfilled: bool, plain: bool) -> bool {
    plain && !backfilled
}

/// Whether a gather needs another source array. `same` says that the last one is that of this slice, if there is a last one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> same == Some(true)))]
pub(super) fn opens_source(same: Option<bool>) -> bool {
    match same {
        Some(same) => !same,
        None => true,
    }
}
