//! What a Drop does with a head that did not park. Verus area `drop_park_step`.
//!
//! A Drop ends a parked head. Ending a head straight from `Hot` is final for a writer that could still park it, so it needs
//! that no writer can: neither the one that this node holds, nor one on another node.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum AfterFailedPark {
    /// The caller gets the refusal of the park and orders the Drop again.
    Refuse,
    /// The head ends from `Hot` once the writer on the other node is proved gone.
    ProveWriterGone,
    EndFromHot,
}

/// `held` says that this node holds a writer of the database, and `lasting` that its park fails on every retry. `ends_from_hot`
/// says that the head was read and no writer can park it, and `elsewhere` that it names a writer on another node.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Refuse <==> (held && !lasting) || !ends_from_hot,
    out is ProveWriterGone ==> elsewhere,
    out is EndFromHot ==> !elsewhere && ends_from_hot,
))]
pub(super) fn after_failed_park(held: bool, lasting: bool, ends_from_hot: bool, elsewhere: bool) -> AfterFailedPark {
    if (held && !lasting) || !ends_from_hot {
        AfterFailedPark::Refuse
    } else if elsewhere {
        AfterFailedPark::ProveWriterGone
    } else {
        AfterFailedPark::EndFromHot
    }
}
