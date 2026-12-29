//! Which ended database can still be forked.
//!
//! `verification/verus/w20_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a database ended.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Ending {
    /// Its id was retired before any birth.
    Unborn,
    Dropped,
    Sealed,
    Lost,
}

/// Whether the cut at which a database ended can be forked while its forks are retained.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> ending is Sealed))]
pub(super) fn end_can_be_forked(ending: Ending) -> bool {
    match ending {
        Ending::Sealed => true,
        Ending::Unborn | Ending::Dropped | Ending::Lost => false,
    }
}
