//! What an image that was read proves of a checkpoint, and how the failure of a read is told.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Fault { Corrupted, Unsupported, Unreachable }

/// A birth root names no checkpoint of its own, and another database's root says nothing of this one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (own_checkpoint && owned)))]
pub(crate) fn confirms(own_checkpoint: bool, owned: bool) -> bool {
    own_checkpoint && owned
}

/// Only damage is told as such. What another build may read is not, and neither is a store that does not answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Fault::Corrupted => damaged,
        Fault::Unsupported => !damaged && foreign,
        Fault::Unreachable => !damaged && !foreign,
    },
))]
pub(crate) fn fault(damaged: bool, foreign: bool) -> Fault {
    if damaged { Fault::Corrupted } else if foreign { Fault::Unsupported } else { Fault::Unreachable }
}
