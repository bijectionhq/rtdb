#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::{Lsn, Version};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Freezes the live rows through `through_tx` for a flush cut, at the tip the cut's root covers.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FlushCut {
    /// A writer's cut of its own tip, the record after it.
    Own { through_tx: Version },
    /// A claim's cut at the boundary `end`, the position before its own, where a writer took over the log: it freezes every
    /// row not yet in files through `end`, and has no `through_tx` when there is none.
    Boundary { end: Lsn, through_tx: Option<Version> },
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl FlushCut {
    /// The newest transaction the cut freezes, if any.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match *self {
            Self::Own { through_tx } => Some(through_tx),
            Self::Boundary { through_tx, .. } => through_tx,
        },
    ))]
    pub fn through_tx(&self) -> Option<Version> {
        match self {
            Self::Own { through_tx } => Some(*through_tx),
            Self::Boundary { through_tx, .. } => *through_tx,
        }
    }
}
