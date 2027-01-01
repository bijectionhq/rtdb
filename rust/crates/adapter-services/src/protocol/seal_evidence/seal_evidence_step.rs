//! Pure Verus-verified validation and continuity predicates for `adapter-services/src/protocol/seal_evidence.rs`.
//!
//! `verification/verus/w12_ta_steps` mounts this file and `rust/crates/adapter-server` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// An exact floor carries both its seal and its frame before packing and after admission.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Debug, PartialEq, Eq)]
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

/// The packet is traversed in log order, so the first match precedes any repeated version.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if actual == requested { Some(at) } else { None },
))]
pub(super) fn version_candidate(at: u64, actual: u64, requested: u64) -> Option<u64> {
    if actual == requested { Some(at) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (exact && genesis_bytes <= maximum),
))]
pub(super) fn batch_admissible(exact: bool, genesis_bytes: usize, maximum: usize) -> bool {
    exact && genesis_bytes <= maximum
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match field {
        Some(value) => out == Ok(value),
        None => out == Err(()),
    },
))]
pub(super) fn required_field<T>(field: Option<T>) -> Result<T, ()> {
    match field {
        Some(value) => Ok(value),
        None => Err(()),
    }
}

/// Wire identifiers and frame digests must match in length and in every byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> left@ == right@))]
pub(crate) fn same_evidence_bytes(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() { return false; }
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= left@.len(),
            left@.len() == right@.len(),
            forall|j: int| 0 <= j < i ==> #[trigger] left@[j] == right@[j],
        decreases left@.len() - i,
    ))]
    while i < left.len() {
        if left[i] != right[i] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(left@[i as int] != right@[i as int]); }
            return false;
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(left@ =~= right@); }
    true
}

/// Both coordinates in a restore receipt carry the time of its cap.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((marker, cap_time), (cap, cap_time)),
))]
pub(super) fn restore_coordinates(marker: u64, cap: u64, cap_time: Option<i64>) -> ((u64, Option<i64>), (u64, Option<i64>)) {
    ((marker, cap_time), (cap, cap_time))
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn an_exact_batch_includes_the_limit_and_identity_requires_every_byte() {
        assert!(batch_admissible(true, 64, 64));
        assert!(!batch_admissible(true, 65, 64));
        assert!(!batch_admissible(false, 64, 64));
        assert!(same_evidence_bytes(&[1, 2], &[1, 2]));
        assert!(!same_evidence_bytes(&[1, 2], &[1]));
        assert!(!same_evidence_bytes(&[1, 2], &[1, 3]));
    }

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

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if valid { Some(position) } else { None },
))]
pub(super) fn floor_position(valid: bool, position: u64) -> Option<u64> {
    if valid { Some(position) } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn even_genesis_requires_a_matching_database() {
    assert_eq!(floor_position(false, 0), None);
    assert_eq!(floor_position(true, 0), Some(0));
}
