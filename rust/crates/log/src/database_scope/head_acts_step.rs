//! Which successor may take each kind of evidence supplied by a head replacement.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::end_step::{Act, After, Delivery, admits};

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (after is Hot)))]
pub(super) fn wake(after: After) -> bool {
    matches!(after, After::Hot)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (after is Moved)))]
pub(super) fn move_pool(after: After) -> bool {
    matches!(after, After::Moved)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (after is Parked)))]
pub(super) fn park(after: After) -> bool {
    matches!(after, After::Parked)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (after is Ended)))]
pub(super) fn end(after: After) -> bool {
    matches!(after, After::Ended)
}

/// Only the recovery of a writer or its terminal seal can carry a held batch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if (act is Wake && after is Hot) || (act is End && after is Ended) {
        Some(Delivery::Recover(batch))
    } else { None },
))]
pub(super) fn held<H, S>(act: Act, after: After, batch: H) -> Option<Delivery<H, S>> {
    if matches!(act, Act::Wake | Act::End) && admits(act, after) {
        Some(Delivery::Recover(batch))
    } else { None }
}

/// A plain seal has no evidence to attach. Only the unrestricted seal takes every successor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match act {
        Act::Any => Some(Delivery::Plain),
        Act::Wake => if after is Hot { Some(Delivery::Plain) } else { None },
        Act::Move => if after is Moved { Some(Delivery::Plain) } else { None },
        Act::Park => if after is Parked { Some(Delivery::Plain) } else { None },
        Act::End => if after is Ended { Some(Delivery::Plain) } else { None },
    },
))]
pub(super) fn direct<H, S>(act: Act, after: After) -> Option<Delivery<H, S>> {
    if admits(act, after) { Some(Delivery::Plain) } else { None }
}

/// A roll carries the exact segment from which its writer rolls.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if after is Hot { Some(Delivery::Roll(from)) } else { None },
))]
pub(super) fn writer<H, S>(after: After, from: S) -> Option<Delivery<H, S>> {
    if wake(after) { Some(Delivery::Roll(from)) } else { None }
}
