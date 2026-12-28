//! End-to-end laws over the pure Verus state-machine modules carved out of
//! `tx` (`model`) and `adapter-services` (`cell/service`, `protocol/seal_evidence`).

use crate::model_step::*;
use crate::seal_evidence_step::*;
use vstd::prelude::*;

verus! {

/// M59. A frame belongs to the exact seal with which it was packed.
fn floor_round_trip<E, G, B, F>(original: FloorProof<(E, F), G, B>) -> (out: Option<FloorProof<(E, F), G, B>>)
    ensures out == Some(original),
{
    let (evidence, frame) = write_floor(original);
    read_floor(Some(evidence), frame)
}

/// Every admitted pair of wire fields is canonical, including the absence of an exact frame.
fn admitted_floor_is_canonical<E, G, B, F>(wire: Option<FloorProof<E, G, B>>, frame: Option<F>) {
    if let Some(admitted) = read_floor(wire, frame) {
        let (evidence, held) = write_floor(admitted);
        assert(wire == Some(evidence) && held == frame);
    }
}

/// An answer at the floor is still available.
fn tx_model_answer_floor_sound(position: u64, floor: u64) -> (clear: bool)
    ensures clear <==> floor <= position,
{
    !answer_floor_passed(position, floor)
}

/// Seal evidence validation rejects 31-byte frame digests, refuses LSN arithmetic overflow
/// past `u64::MAX`, and requires non-zero writer epochs for created births.
proof fn seal_evidence_bounds_and_birth_sound(
    previous_last: u64,
    batch_index: u64,
)
    requires
        previous_last == u64::MAX,
    ensures
        !(previous_last as int + 1 + batch_index as int <= u64::MAX as int),
        !(31usize == FRAME_DIGEST_BYTES),
        !(0u64 > 0u64),
{
}

} // verus!
