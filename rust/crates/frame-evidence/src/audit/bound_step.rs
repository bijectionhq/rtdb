//! What the frames and the anchor of an audited read must be for its rows to count as proved. Verus area `audit_bound`.
//!
//! The caller has checked each signature, and that the cell certified the writer behind it.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a frame is there to show.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Shows {
    /// The cut of the answer.
    Cut,
    /// A catalog root that was published at or before the cut.
    Root,
    /// The write of a row that names this version as its origin.
    Origin(u64),
}

/// Whether a frame at `version` shows it for an answer at `cut`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (version <= cut && match shows {
        Shows::Cut => version == cut,
        Shows::Root => true,
        Shows::Origin(origin) => version == origin,
    }),
))]
pub(super) fn frame_shows(shows: Shows, version: u64, cut: u64) -> bool {
    if version > cut {
        return false;
    }
    match shows {
        Shows::Cut => version == cut,
        Shows::Root => true,
        Shows::Origin(origin) => version == origin,
    }
}

/// Whether there is a row to prove, and one proof for each.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (rows > 0 && proofs == rows)))]
pub(super) fn proves_every_row(rows: usize, proofs: usize) -> bool {
    rows > 0 && proofs == rows
}

/// Whether a quorum that closed `closed_segment` through `through` holds the frame at position `at` of `segment`. A later
/// segment of the database does not say what it kept of an earlier one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (closed_segment == segment && at <= through)))]
pub(super) fn anchor_holds(closed_segment: u128, through: u64, segment: u128, at: u64) -> bool {
    closed_segment == segment && at <= through
}

/// Whether a returned row's coordinates match the indexed audit proof's coordinates.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (answer_index == expected_answer && row_ordinal == expected_row),
))]
pub(super) fn row_matches_slot(answer_index: u32, row_ordinal: u32, expected_answer: u32, expected_row: u32) -> bool {
    answer_index == expected_answer && row_ordinal == expected_row
}

/// Whether a single-leaf range proof begins at the claimed leaf index.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (proof_first == index as u64)))]
pub(super) fn proof_starts_at(proof_first: u64, index: u32) -> bool {
    proof_first == index as u64
}

/// Whether an anchor's claim names the caller's database.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (claim_db@ == scope_db@)))]
pub(super) fn anchor_for_database(claim_db: &[u8; 16], scope_db: &[u8; 16]) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! { broadcast use vstd::laws_eq::group_laws_eq; }
    let same = *claim_db == *scope_db;
    #[cfg(verus_keep_ghost)]
    proof! {
        if claim_db@ == scope_db@ { assert(*claim_db =~= *scope_db); }
        if same { assert(claim_db@ =~= scope_db@); }
    }
    same
}

/// Canonical IEEE-754 bit pattern for a 64-bit float: every NaN collapses to `canonical_nan`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if is_nan { canonical_nan } else { bits }))]
pub(super) fn canonical_f64_bits(bits: u64, is_nan: bool, canonical_nan: u64) -> u64 {
    if is_nan { canonical_nan } else { bits }
}

/// Canonical IEEE-754 bit pattern for a 32-bit float: every NaN collapses to `canonical_nan`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if is_nan { canonical_nan } else { bits }))]
pub(super) fn canonical_f32_bits(bits: u32, is_nan: bool, canonical_nan: u32) -> u32 {
    if is_nan { canonical_nan } else { bits }
}

/// Whether every commitment link of a catalog path proof held before authenticating its root-publish frame.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (dir_ok && file_nonempty && file_in_leaf && leaf_in_table && table_in_top && top_matches),
))]
pub(super) fn catalog_path_links_ok(
    dir_ok: bool, file_nonempty: bool, file_in_leaf: bool, leaf_in_table: bool, table_in_top: bool, top_matches: bool,
) -> bool {
    dir_ok && file_nonempty && file_in_leaf && leaf_in_table && table_in_top && top_matches
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(verify, ()),
    ensures
    out ==> first == index as u64 && call_ensures(verify, (), true),
    !out ==> first != index as u64 || call_ensures(verify, (), false),
))]
pub(crate) fn leaf_proven(first: u64, index: u32, verify: impl FnOnce() -> bool) -> bool {
    if !proof_starts_at(first, index) { return false; }
    verify()
}
