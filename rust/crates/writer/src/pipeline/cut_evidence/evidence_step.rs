//! Pure Verus-verified cut-evidence admission, birth-copy, and pack-window decisions
//! for `writer/src/pipeline/cut_evidence.rs`.
//!
//! `verification/verus/w9_we_steps` mounts this file and `rust/crates/writer` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a requested version lies strictly below the database's own birth version (inherited history).
#[cfg_attr(verus_keep_ghost, verus_spec(inherited =>
    ensures
        inherited == (version < birth_version),
))]
pub fn born_above_version(version: u64, birth_version: u64) -> bool {
    version < birth_version
}

/// Whether a segment lookup at position `at` is within the applied `head` prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(within =>
    ensures
        within == (at <= head),
))]
pub fn segment_within_head(at: u64, head: u64) -> bool {
    at <= head
}

/// Whether `ensure_durable_birth` must publish a durable birth copy for a segment covering `base..=through`.
#[cfg_attr(verus_keep_ghost, verus_spec(needed =>
    ensures
        needed == (through >= base && owes_copy),
))]
pub fn birth_copy_needed(through: u64, base: u64, owes_copy: bool) -> bool {
    through >= base && owes_copy
}

/// Whether the log page read for archiving a birth batch matches the segment, base LSN, seal end, and single-record shape.
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid == (same_segment && same_from && last_eq_at && single_record),
))]
pub fn archive_birth_page_valid(
    same_segment: bool,
    same_from: bool,
    last_eq_at: bool,
    single_record: bool,
) -> bool {
    same_segment && same_from && last_eq_at && single_record
}

/// Whether a decoded birth-batch opening is authenticated (commitment matches plain commit and header is genesis).
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid == (commitment_matches && is_genesis),
))]
pub fn archive_birth_opening_valid(commitment_matches: bool, is_genesis: bool) -> bool {
    commitment_matches && is_genesis
}

/// Whether a cut-evidence lookup may read from the live writer's recent-frame memory cache (never for parked views).
#[cfg_attr(verus_keep_ghost, verus_spec(uses =>
    ensures
        uses == !is_parked,
))]
pub fn evidence_uses_memory(is_parked: bool) -> bool {
    !is_parked
}

/// Whether a writer refusal to re-sign a batch is a definitive answer (rather than an unreadable error).
#[cfg_attr(verus_keep_ghost, verus_spec(final_answer =>
    ensures
        final_answer == (not_found || uncommitted || fenced || not_writer),
))]
pub fn signs_no_more_refusal(
    not_found: bool,
    uncommitted: bool,
    fenced: bool,
    not_writer: bool,
) -> bool {
    not_found || uncommitted || fenced || not_writer
}

/// Whether fold metadata indicates this database was born from another database (fork edge or loss successor).
#[cfg_attr(verus_keep_ghost, verus_spec(born =>
    ensures
        born == (has_birth_edge || succeeds_loss),
))]
pub fn born_of_another_meta(has_birth_edge: bool, succeeds_loss: bool) -> bool {
    has_birth_edge || succeeds_loss
}

/// Computes the bounded page-read window `min(last - at + 1, page_cap)` without overflow for `at <= last`.
#[cfg_attr(verus_keep_ghost, verus_spec(window =>
    requires
        at <= last,
        page_cap > 0,
    ensures
        1 <= window && window <= page_cap,
        (window as int) <= (last - at) + 1,
        (window == page_cap) || ((window as int) == (last - at) + 1),
))]
pub fn sealed_pack_read_window(at: u64, last: u64, page_cap: u64) -> u64 {
    let remaining = last - at;
    if remaining < page_cap {
        remaining + 1
    } else {
        page_cap
    }
}

/// Whether a writer's in-memory recent-frame cache is eligible to answer a cut lookup (cache holds `at` and seat exists).
#[cfg_attr(verus_keep_ghost, verus_spec(eligible =>
    ensures
        eligible == (holds_at && has_seat),
))]
pub fn recent_frame_eligible(holds_at: bool, has_seat: bool) -> bool {
    holds_at && has_seat
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (own && covers),
))]
pub(super) fn puncture_covered(own: bool, covers: bool) -> bool {
    own && covers
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_segment && !restore_only),
))]
pub(super) fn needs_sealed_read(restore_only: bool, same_segment: bool) -> bool {
    !restore_only && same_segment
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (segment && start && contiguous),
))]
pub(super) fn puncture_page_matches(segment: bool, start: bool, contiguous: bool) -> bool {
    segment && start && contiguous
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (version < cut || version < floor),
))]
pub(super) fn below_certificate_cut(version: u64, cut: u64, floor: u64) -> bool {
    version < cut || version < floor
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (genesis == (birth && first == base)),
))]
pub(super) fn pack_birth_matches(first: u64, base: u64, birth: bool, genesis: bool) -> bool {
    (first == base && birth) == genesis
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (cursor == database),
))]
pub(super) fn trim_owner(cursor: u128, database: u128) -> bool {
    cursor == database
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == !(seated || parked),
))]
pub(super) fn segment_unlooked(seated: bool, parked: bool) -> bool {
    !seated && !parked
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (names_log && answers),
))]
pub(super) fn recent_seal_usable(names_log: bool, answers: bool) -> bool {
    names_log && answers
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (unavailable || peer_io || log_unavailable),
))]
pub(super) fn unavailable_link_source(unavailable: bool, peer_io: bool, log_unavailable: bool) -> bool {
    unavailable || peer_io || log_unavailable
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (!has_birth && replaced),
))]
pub(super) fn unknown_predecessor(has_birth: bool, replaced: bool) -> bool {
    !has_birth && replaced
}
