//! The labels that a write to state without a label needs. Verus area `label_ceiling`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// State of the whole database that has no label.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Unlabelled {
    /// A fence holds back the writes of others under every label.
    Fence,
    /// The guards of every writer can name a global, and a settlement ends the counter of any actor, which only a reader of
    /// every label learns.
    GlobalOrCounter,
}

/// Whether a caller may make its writes to `state`, if the submission has any.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (writes ==> writes_every_label && (state is GlobalOrCounter ==> reads_every_label)),
))]
pub(super) fn admits(state: Unlabelled, writes: bool, reads_every_label: bool, writes_every_label: bool) -> bool {
    if !writes {
        return true;
    }
    match state {
        Unlabelled::Fence => writes_every_label,
        Unlabelled::GlobalOrCounter => writes_every_label && reads_every_label,
    }
}
