//! Only an unborn retirement or a drop backed by its order can release storage.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Recorded {
    Live,
    Unborn,
    Dropped(u64),
    Sealed,
    Lost,
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Over<D> {
    Dropped { end: u64, order: D },
    Unborn,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match recorded {
        Recorded::Unborn => out == Some(Over::Unborn),
        Recorded::Dropped(end) => match drop_order {
            Some(order) => out == Some(Over::Dropped { end, order }),
            None => out == None,
        },
        Recorded::Live | Recorded::Sealed | Recorded::Lost => out == None,
    },
))]
pub(super) fn eligible<D>(recorded: Recorded, drop_order: Option<D>) -> Option<Over<D>> {
    match (recorded, drop_order) {
        (Recorded::Dropped(end), Some(order)) => Some(Over::Dropped { end, order }),
        (Recorded::Unborn, _) => Some(Over::Unborn),
        (Recorded::Dropped(_), None) | (Recorded::Live | Recorded::Sealed | Recorded::Lost, _) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match *over {
        Over::Dropped { order, .. } => match out { Some(value) => *value == order, None => false },
        Over::Unborn => out is None,
    },
))]
pub(super) fn disposal_order<D>(over: &Over<D>) -> Option<&D> {
    match over {
        Over::Dropped { order, .. } => Some(order),
        Over::Unborn => None,
    }
}
