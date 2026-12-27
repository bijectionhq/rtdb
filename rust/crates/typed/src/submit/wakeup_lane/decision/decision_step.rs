//! Which interests see a change, and which loss and which event a commit may name.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// An enrollment without a filter selects every place. `admits` is what the filter says of one.
pub open spec fn selected(admits: Option<bool>) -> bool { admits != Some(false) }

}

/// Whether a loss is told at the last version that it covers.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (through < decided || decided < through)))]
pub(super) fn told_at_its_end(through: u64, decided: u64) -> bool {
    through == decided
}

/// Whether an enrollment selects a place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> selected(admits)))]
pub(super) fn selects(admits: Option<bool>) -> bool {
    match admits {
        Some(admitted) => admitted,
        None => true,
    }
}

/// Whether an interest sees a change of a place. One that was enrolled at the change or behind it sees none of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> enrolled_later || !selected(admits)))]
pub(super) fn sees_change(enrolled_later: bool, admits: Option<bool>) -> bool {
    !enrolled_later && selects(admits)
}

/// Whether an event is the one that a wake waits for. `pending` is `None` where there is no wake.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> pending == Some(true)))]
pub(super) fn is_awaited(pending: Option<bool>) -> bool {
    match pending {
        Some(same) => same,
        None => false,
    }
}

/// Where an interest stands in the sweep of a table. One without a range meets every hash, so it stands at the first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures start matches Some(first) ==> out == first, start is None ==> out == 0,
))]
pub(super) fn sweep_start(start: Option<u32>) -> u32 {
    match start {
        Some(first) => first,
        None => 0,
    }
}
