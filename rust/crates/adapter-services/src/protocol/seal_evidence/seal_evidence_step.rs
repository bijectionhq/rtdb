//! Pure Verus-verified validation and continuity predicates for `adapter-services/src/protocol/seal_evidence.rs`.
//!
//! `verification/verus/w12_ta_steps` mounts this file and `rust/crates/adapter-server` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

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

/// Whether the created birth's database id and writer epoch are well-formed and bound to the log that holds it.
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

/// Whether the frame that an opening opens lies in the claimed database at the marker that the opening names.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (db_matches && at == marker),
))]
pub fn restored_opening_placed(db_matches: bool, at: u64, marker: u64) -> bool {
    db_matches && at == marker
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
pub fn genesis_floor_valid(
    start_position: u64,
    has_time_micros: bool,
    genesis_position: u64,
) -> bool {
    start_position == 0 && !has_time_micros && genesis_position == 0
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
