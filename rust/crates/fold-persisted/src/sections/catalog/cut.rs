#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::{Lsn, Version};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The bytes of a [`FlushCut`]'s seal: Logkeeper's batch seal, `last ‖ previous_last ‖ previous ‖ chain ‖ plain_root ‖ commit ‖ signature`.
pub const BATCH_SEAL_BYTES: usize = 8 + 8 + 32 + 32 + 32 + 8 + 64;

#[cfg(verus_keep_ghost)]
verus! {
    impl FlushCut {
        pub proof fn seal_width() ensures BATCH_SEAL_BYTES == 184 {}
    }
}

/// Freezes the live rows through `through_tx` for a flush cut, at the tip the cut's root covers.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum FlushCut {
    /// A writer's cut of its own tip, the record after it, with its committed seal over that tip.
    Own { through_tx: Version, seal: [u8; BATCH_SEAL_BYTES] },
    /// A claim's cut at the boundary `end`, the predecessor end of the segment whose first record it is: it freezes every
    /// row not yet in files through `end`, and has no `through_tx` when there is none.
    Boundary { end: Lsn, through_tx: Option<Version> },
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl FlushCut {
    /// The newest transaction the cut freezes, if any.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match *self {
            Self::Own { through_tx, .. } => Some(through_tx),
            Self::Boundary { through_tx, .. } => through_tx,
        },
    ))]
    pub fn through_tx(&self) -> Option<Version> {
        match self {
            Self::Own { through_tx, .. } => Some(*through_tx),
            Self::Boundary { through_tx, .. } => *through_tx,
        }
    }
}
