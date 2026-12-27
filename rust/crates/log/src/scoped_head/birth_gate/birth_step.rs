//! Which markers a birth gate may activate.
//!
//! `verification/verus/w31_c08_steps` mounts this file and `rust/crates/log` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a marker belongs to the gate that is read after it. Every helper raises the gate before it creates a marker, so
/// one of a later generation is of no birth that this gate knows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> marked <= gate))]
pub(super) fn marker_stands(marked: u64, gate: u64) -> bool {
    marked <= gate
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (same_key && birth),
))]
pub(super) fn initial_slot(same_key: bool, birth: bool) -> bool {
    same_key && birth
}

pub(super) enum FinishError<E> {
    Lost,
    Ambiguous,
    Refused(E),
    Failed,
}

/// Once the gate is stored, a lost or ambiguous finish requires an exact head read.
/// Preserve a definite refusal and report any other failure as uncertain.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match reply {
        Ok(tag) => Ok(Some(tag)),
        Err(FinishError::Lost) | Err(FinishError::Ambiguous) => Ok(None),
        Err(FinishError::Refused(error)) => Err(error),
        Err(FinishError::Failed) => Err(unknown),
    },
))]
pub(super) fn finish_reply_step<T, E>(reply: Result<T, FinishError<E>>, unknown: E) -> Result<Option<T>, E> {
    match reply {
        Ok(tag) => Ok(Some(tag)),
        Err(FinishError::Lost | FinishError::Ambiguous) => Ok(None),
        Err(FinishError::Refused(error)) => Err(error),
        Err(FinishError::Failed) => Err(unknown),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_created_gate_needs_readback_after_losing_the_finish() {
        let finish = |reply: Result<u8, FinishError<u8>>| finish_reply_step(reply, 9);
        assert_eq!(finish(Ok(7)), Ok(Some(7)));
        assert_eq!(finish(Err(FinishError::Lost)), Ok(None));
        assert_eq!(finish(Err(FinishError::Ambiguous)), Ok(None));
        assert_eq!(finish(Err(FinishError::Refused(8))), Err(8));
        assert_eq!(finish(Err(FinishError::Failed)), Err(9));
    }
}
