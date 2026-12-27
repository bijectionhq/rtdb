//! Pure Verus-verified validation and continuity predicates for `adapter-services/src/protocol/seal_evidence.rs`.
//!
//! `verification/verus/w12_ta_steps` mounts this file and `rust/crates/adapter-server` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Expected byte width of a frame digest (`SHA-256`).
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const FRAME_DIGEST_BYTES: usize = 32;
/// Expected byte width of a segment identifier (`u128`).
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const SEGMENT_ID_BYTES: usize = 16;

/// Where `decode` obtains the `SegmentGenesis` for a `SealEvidence` payload.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum GenesisSource {
    DecodeInline,
    UseKnown,
    UnknownSegment,
}

/// An exact floor carries both its seal and its frame before packing and after admission.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum FloorProof<E, G, B> {
    Exact(E),
    Genesis(G),
    Fork(B),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match evidence {
        FloorProof::Exact((seal, frame)) => out == (FloorProof::Exact(seal), Some(frame)),
        FloorProof::Genesis(genesis) => out == (FloorProof::Genesis(genesis), None),
        FloorProof::Fork(birth) => out == (FloorProof::Fork(birth), None),
    },
))]
pub(crate) fn write_floor<E, G, B, F>(evidence: FloorProof<(E, F), G, B>) -> (FloorProof<E, G, B>, Option<F>) {
    match evidence {
        FloorProof::Exact((seal, frame)) => (FloorProof::Exact(seal), Some(frame)),
        FloorProof::Genesis(genesis) => (FloorProof::Genesis(genesis), None),
        FloorProof::Fork(birth) => (FloorProof::Fork(birth), None),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match (evidence, frame) {
        (Some(FloorProof::Exact(seal)), Some(held)) => out == Some(FloorProof::Exact((seal, held))),
        (Some(FloorProof::Genesis(genesis)), None) => out == Some(FloorProof::Genesis(genesis)),
        (Some(FloorProof::Fork(birth)), None) => out == Some(FloorProof::Fork(birth)),
        _ => out is None,
    },
))]
pub(crate) fn read_floor<E, G, B, F>(
    evidence: Option<FloorProof<E, G, B>>, frame: Option<F>,
) -> Option<FloorProof<(E, F), G, B>> {
    match (evidence, frame) {
        (Some(FloorProof::Exact(seal)), Some(held)) => Some(FloorProof::Exact((seal, held))),
        (Some(FloorProof::Genesis(genesis)), None) => Some(FloorProof::Genesis(genesis)),
        (Some(FloorProof::Fork(birth)), None) => Some(FloorProof::Fork(birth)),
        (None, _) | (Some(FloorProof::Exact(_)), None)
        | (Some(FloorProof::Genesis(_) | FloorProof::Fork(_)), Some(_)) => None,
    }
}

/// Whether a parked head cut matches the parked `through` position and the head's `database_id`.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (cut_position == Some(parked_through) && cut_db_matches),
))]
pub fn parked_cut_matches(cut_position: Option<u64>, parked_through: u64, cut_db_matches: bool) -> bool {
    cut_position == Some(parked_through) && cut_db_matches
}

/// Whether a parked Exact evidence carries `SealKind::Exact` and a 32-byte frame digest.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (is_exact_kind && has_frame_digest && frame_digest_len == FRAME_DIGEST_BYTES),
))]
pub fn parked_exact_shape_valid(
    is_exact_kind: bool,
    has_frame_digest: bool,
    frame_digest_len: usize,
) -> bool {
    is_exact_kind && has_frame_digest && frame_digest_len == FRAME_DIGEST_BYTES
}

/// Whether a verified parked Exact batch holds `parked_through`, ends at `parked_through`, and matches chain and database.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (verified_holds_through && seal_last == parked_through && chain_matches && db_matches),
))]
pub fn parked_exact_continuity_valid(
    verified_holds_through: bool,
    seal_last: u64,
    parked_through: u64,
    chain_matches: bool,
    db_matches: bool,
) -> bool {
    verified_holds_through && seal_last == parked_through && chain_matches && db_matches
}

/// Whether the home version opened from an exact frame equals the requested version.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (found == expected),
))]
pub fn exact_version_matches(found: u64, expected: u64) -> bool {
    found == expected
}

/// Decides where `decode` obtains the segment genesis given inline byte length and whether a known genesis is held.
#[cfg_attr(verus_keep_ghost, verus_spec(src =>
    ensures
        src is DecodeInline <==> genesis_len > 0usize,
        src is UseKnown <==> (genesis_len == 0usize && has_known),
        src is UnknownSegment <==> (genesis_len == 0usize && !has_known),
))]
pub fn decode_genesis_source(genesis_len: usize, has_known: bool) -> GenesisSource {
    if genesis_len > 0 {
        GenesisSource::DecodeInline
    } else if has_known {
        GenesisSource::UseKnown
    } else {
        GenesisSource::UnknownSegment
    }
}

/// Whether `SealEvidence.seal` carries inline batch-seal bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(has_seal =>
    ensures
        has_seal == (seal_len > 0usize),
))]
pub fn seal_has_batch_bytes(seal_len: usize) -> bool {
    seal_len > 0
}

/// Computes the exact LSN of a frame at `batch_index` following `previous_last`, refusing `u64` overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(lsn) ==> lsn as int == previous_last as int + 1 + batch_index as int,
        out is Some <==> (previous_last as int + 1 + batch_index as int <= u64::MAX as int),
))]
pub fn exact_version_frame_lsn(previous_last: u64, batch_index: u64) -> Option<u64> {
    let first = previous_last.checked_add(1)?;
    first.checked_add(batch_index)
}

/// Whether the genesis and batch of a `CreatedBirthEvidence` establish an empty-predecessor singleton birth at `genesis.base`.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (predecessor_empty
            && genesis_well_formed
            && batch_last == genesis_base
            && batch_prev_last == predecessor_end),
))]
pub fn created_birth_genesis_valid(
    predecessor_empty: bool,
    genesis_well_formed: bool,
    batch_last: u64,
    genesis_base: u64,
    batch_prev_last: u64,
    predecessor_end: u64,
) -> bool {
    predecessor_empty && genesis_well_formed && batch_last == genesis_base && batch_prev_last == predecessor_end
}

/// Whether the created birth's database id and writer epoch are well-formed and bound to the segment genesis.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (db_matches_genesis && !db_is_zero && writer_epoch > 0u64),
))]
pub fn created_birth_identity_valid(
    db_matches_genesis: bool,
    db_is_zero: bool,
    writer_epoch: u64,
) -> bool {
    db_matches_genesis && !db_is_zero && writer_epoch > 0
}

/// Whether a restored record opening's genesis and batch cover the claimed database and marker position.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (db_matches && genesis_well_formed && batch_holds_marker),
))]
pub fn restored_opening_continuity_valid(
    db_matches: bool,
    genesis_well_formed: bool,
    batch_holds_marker: bool,
) -> bool {
    db_matches && genesis_well_formed && batch_holds_marker
}

/// Whether an Exact restorable floor has a strictly positive cut position.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (position > 0u64),
))]
pub fn exact_floor_position_valid(position: u64) -> bool {
    position > 0
}

/// Whether a Genesis restorable floor names version 0 with no timestamp and genesis position 0.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (start_position == 0u64 && !has_time_micros && genesis_position == 0u64),
))]
pub fn genesis_floor_header_valid(
    start_position: u64,
    has_time_micros: bool,
    genesis_position: u64,
) -> bool {
    start_position == 0 && !has_time_micros && genesis_position == 0
}

/// Whether a Genesis restorable floor's segment id and chain base are either both empty or a matching 16-byte segment id.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == ((seg_len == SEGMENT_ID_BYTES && chain_base_matches)
            || (seg_len == 0usize && chain_base_len == 0usize)),
))]
pub fn genesis_floor_chain_valid(
    seg_len: usize,
    chain_base_len: usize,
    chain_base_matches: bool,
) -> bool {
    (seg_len == SEGMENT_ID_BYTES && chain_base_matches) || (seg_len == 0 && chain_base_len == 0)
}

/// Whether a ForkBirth restorable floor matches the requested database, cut position, and timestamp.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (db_matches && birth_position == start_position && birth_time_micros == start_time_micros),
))]
pub fn fork_floor_matches(
    db_matches: bool,
    birth_position: u64,
    start_position: u64,
    birth_time_micros: Option<i64>,
    start_time_micros: Option<i64>,
) -> bool {
    db_matches && birth_position == start_position && birth_time_micros == start_time_micros
}

/// Whether a frame-fact anomaly must be surfaced as `SealRefused::UnsupportedExtension`.
#[cfg_attr(verus_keep_ghost, verus_spec(unsupported =>
    ensures
        unsupported == is_extension_unsupported,
))]
pub fn frame_fact_is_unsupported_extension(is_extension_unsupported: bool) -> bool {
    is_extension_unsupported
}

/// Only the empty point forbids payload bytes at the tag boundary.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum PointForm { Empty, Checkpoint }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out == Some(PointForm::Empty)) <==> (tag == 0 && payload == 0),
    (out == Some(PointForm::Checkpoint)) <==> tag == 1,
    out is None <==> (tag != 1 && (tag != 0 || payload != 0)),
))]
pub(super) fn point_form(tag: u8, payload: usize) -> Option<PointForm> {
    match tag {
        0 if payload == 0 => Some(PointForm::Empty),
        1 => Some(PointForm::Checkpoint),
        _ => None,
    }
}

/// A checkpoint binds all coordinates of the parked head, including the root.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (rooted && same_log && through == parked && same_chain && same_root),
))]
pub(super) fn binds_parked_head(
    rooted: bool, same_log: bool, through: u64, parked: u64, same_chain: bool, same_root: bool,
) -> bool {
    rooted && same_log && through == parked && same_chain && same_root
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::{FloorProof, read_floor, write_floor};

    #[test]
    fn only_a_floor_proved_by_an_exact_seal_carries_a_frame() {
        use FloorProof::{Exact, Fork, Genesis};
        for proof in [Exact((1, 2)), Genesis(3), Fork(4)] {
            let (wire, frame) = write_floor(proof);
            assert!(read_floor(Some(wire), frame).is_some());
        }
        assert_eq!(read_floor::<u8, u8, u8, u8>(Some(Exact(1)), Some(2)), Some(Exact((1, 2))));
        assert_eq!(read_floor::<u8, u8, u8, u8>(Some(Exact(1)), None), None);
        assert_eq!(read_floor::<u8, u8, u8, u8>(Some(Genesis(3)), Some(2)), None);
        assert_eq!(read_floor::<u8, u8, u8, u8>(Some(Fork(4)), Some(2)), None);
        assert_eq!(read_floor::<u8, u8, u8, u8>(None, Some(2)), None);
        assert_eq!(read_floor::<u8, u8, u8, u8>(None, None), None);
    }
}
