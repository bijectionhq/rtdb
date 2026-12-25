//! Which forks a node prepares, and from what parent. Verus area `fork_admission`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ForkShape {
    Admitted,
    /// The child is its own parent.
    OwnParent,
    /// A fork that continues its parent holds every row of it, so it takes no filter.
    FilteredContinuation,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Admitted <==> !own_parent && !(continues && filtered),
    out is OwnParent <==> own_parent,
))]
pub(super) fn fork_shape(own_parent: bool, continues: bool, filtered: bool) -> ForkShape {
    if own_parent {
        ForkShape::OwnParent
    } else if continues && filtered {
        ForkShape::FilteredContinuation
    } else {
        ForkShape::Admitted
    }
}

/// Where the head of the parent is.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ParentHead {
    /// This node writes it, or it is parked.
    Reachable,
    WriterElsewhere,
    /// `moving` says that the End is a pool move, and `keeps_cut` that a terminal parent still holds the cut of the fork.
    Ended { moving: bool, keeps_cut: bool },
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ParentAnswer {
    Forkable,
    /// The writer of the parent prepares its fork, because only it knows the tail.
    AskWriter,
    Ended,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is AskWriter <==> head is WriterElsewhere,
    out is Ended <==> (head matches ParentHead::Ended { moving, keeps_cut } && !moving && !keeps_cut),
))]
pub(super) fn parent_answer(head: ParentHead) -> ParentAnswer {
    match head {
        ParentHead::Reachable => ParentAnswer::Forkable,
        ParentHead::WriterElsewhere => ParentAnswer::AskWriter,
        ParentHead::Ended { moving, keeps_cut } =>
            if moving || keeps_cut { ParentAnswer::Forkable } else { ParentAnswer::Ended },
    }
}
