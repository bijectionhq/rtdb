//! Which fence a loss of a Cell takes, and which closure an image takes next. Verus area `recovery_fence`.
//!
//! A fence retires the writer generation of a lost Cell for good, and one Cell has one generation line. A replay of closures
//! goes forward for each issuer, so none is applied twice.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The writer generation of the Cell, compared with the loss that asks for the fence.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum CellWriters {
    /// `admitted` says that Control admitted exactly this loss.
    Serving { generation: u64, admitted: bool },
    /// `same_loss` says that this loss retired the Cell at `generation`.
    Retired { generation: u64, same_loss: bool },
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum FenceStep {
    /// The fence of this loss stands, and a retry gets it.
    Standing,
    /// The Cell retires at this generation.
    Retire(u64),
    /// The recorded fence does not follow the generation that the loss expects.
    Broken,
    /// Another generation or another loss decided.
    Refuse,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches FenceStep::Retire(next) ==> next == expected + 1
        && writers == (CellWriters::Serving { generation: expected, admitted: true }),
    writers == (CellWriters::Serving { generation: expected, admitted: true }) && expected < u64::MAX ==> out is Retire,
    out is Standing <==> (writers matches CellWriters::Retired { generation, same_loss } && same_loss && generation == expected + 1),
    out is Broken <==> (writers matches CellWriters::Retired { generation, same_loss } && same_loss && generation != expected + 1),
))]
pub(super) fn fence_step(writers: CellWriters, expected: u64) -> FenceStep {
    match (writers, expected.checked_add(1)) {
        (CellWriters::Retired { generation, same_loss: true }, Some(next)) =>
            if generation == next { FenceStep::Standing } else { FenceStep::Broken },
        (CellWriters::Retired { same_loss: true, .. }, None) => FenceStep::Broken,
        (CellWriters::Serving { generation, admitted: true }, Some(next)) =>
            if generation == expected { FenceStep::Retire(next) } else { FenceStep::Refuse },
        (CellWriters::Serving { .. } | CellWriters::Retired { same_loss: false, .. }, _) => FenceStep::Refuse,
    }
}

/// Whether a closure at `position` is the next one of its issuer, whose last applied one is at `previous`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> named && (previous matches Some(previous) ==> previous < position),
))]
pub(super) fn closure_follows(named: bool, previous: Option<u64>, position: u64) -> bool {
    named && match previous {
        Some(previous) => previous < position,
        None => true,
    }
}
