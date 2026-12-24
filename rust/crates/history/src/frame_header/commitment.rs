//! What a continuing frame's signed header commits beside its payload, and the one rule for a decision.
//!
//! The writer builds the commitment with [`of_decision`] and every opening checks it with [`names_decision`]. So a header
//! that opens names exactly the decision its body records: that decision's commitment where there is one, and nothing
//! where there is none (`Faithful` in the reply theorem, `RTDB.System.Compose.SignedLog`).

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Additional evidence carried by a continuing frame's public commitment.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Commitment<Idle> {
    /// `HEADER_RESTORE`: a `Restored` marker's control fields, opened through [`super::RestoredRecordOpening`]. Untimed only.
    Restore([u8; 32]),
    /// The widening floor and membership headers for earlier segments whose rounds the idle Beacon folds.
    IdleTail(Idle),
    /// `HEADER_DECISION`: the salted commitment to the outcome a typed decision recorded at this frame's cut. Committed only.
    Decision([u8; 32]),
}

#[cfg(verus_keep_ghost)]
verus! {

/// The decision a commitment names.
pub open spec fn named<Idle>(commitment: Option<Commitment<Idle>>) -> Option<Seq<u8>> {
    match commitment {
        Some(Commitment::Decision(digest)) => Some(digest@),
        _ => None,
    }
}

pub open spec fn recorded(decision: Option<[u8; 32]>) -> Option<Seq<u8>> {
    match decision {
        Some(digest) => Some(digest@),
        None => None,
    }
}

/// The commitment is exactly what the recorded decision requires. A frame without a decision commits nothing.
pub open spec fn commits<Idle>(commitment: Option<Commitment<Idle>>, decision: Option<[u8; 32]>) -> bool {
    &&& named(commitment) == recorded(decision)
    &&& decision is None ==> commitment is None
}

} // verus!

/// The commitment the header of a frame that records `decision` carries.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures commits(out, decision),
))]
pub fn of_decision<Idle>(decision: Option<[u8; 32]>) -> Option<Commitment<Idle>> {
    match decision {
        Some(digest) => Some(Commitment::Decision(digest)),
        None => None,
    }
}

/// Whether a header's commitment is exactly the recorded decision's, and absent without one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == commits(*commitment, decision),
))]
pub fn names_decision<Idle>(commitment: &Option<Commitment<Idle>>, decision: Option<[u8; 32]>) -> bool {
    match (commitment, decision) {
        (Some(Commitment::Decision(left)), Some(right)) => {
            let equal = *left == right;
            #[cfg(verus_keep_ghost)]
            proof! {
                if equal { assert(left@ =~= right@); }
            }
            equal
        }
        (None, None) => true,
        _ => false,
    }
}

/// The commitment of the recorded typed decision a header names, which is all a reply's reader may rely on.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures recorded(out) == named(*commitment),
))]
pub fn decision<Idle>(commitment: &Option<Commitment<Idle>>) -> Option<[u8; 32]> {
    match commitment {
        Some(Commitment::Decision(digest)) => Some(*digest),
        _ => None,
    }
}
