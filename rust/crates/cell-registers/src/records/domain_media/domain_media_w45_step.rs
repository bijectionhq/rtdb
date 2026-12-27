//! What a move of a domain's media does with the record it finds.
//!
//! `verification/verus/w45_c10_steps` mounts this file and `rust/crates/cell-registers` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum MoveStep<T> {
    /// The domain has the new media already.
    Complete,
    /// The domain has the old media, whose record goes first.
    Release(T),
    /// The domain has media that this move does not name.
    Refuse(T),
    /// An earlier call took the old record away.
    Resume,
}

#[cfg(verus_keep_ghost)]
verus! {

/// `held` tells whether the record names the new media, whether it names the old ones, and the record.
pub(super) open spec fn planned<T>(held: Option<(bool, bool, T)>) -> MoveStep<T> {
    match held {
        None => MoveStep::Resume,
        Some((moved, old, record)) => {
            if moved { MoveStep::Complete } else if old { MoveStep::Release(record) } else { MoveStep::Refuse(record) }
        },
    }
}

}

/// A record that names both, because the move changes nothing, is complete and is not deleted.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == planned(held)))]
pub(super) fn move_step<T>(held: Option<(bool, bool, T)>) -> MoveStep<T> {
    match held {
        None => MoveStep::Resume,
        Some((true, _, _)) => MoveStep::Complete,
        Some((false, true, record)) => MoveStep::Release(record),
        Some((false, false, record)) => MoveStep::Refuse(record),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::{MoveStep, move_step};

    #[test]
    fn only_the_old_media_are_released() {
        assert!(matches!(move_step(Some((false, true, 7))), MoveStep::Release(7)));
        assert!(matches!(move_step(Some((false, false, 7))), MoveStep::Refuse(7)));
        assert!(matches!(move_step(Some((true, false, 7))), MoveStep::Complete));
        assert!(matches!(move_step(Some((true, true, 7))), MoveStep::Complete));
        assert!(matches!(move_step::<u8>(None), MoveStep::Resume));
    }
}
