//! Whom one maintenance cycle answers, and whether another one follows it at once.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a cycle ended.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum CycleEnd {
    /// The run was cancelled meanwhile, whatever the cycle says of itself.
    Cancelled,
    Failed,
    Settled,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn ended(cancelled: bool, failed: bool) -> CycleEnd {
    if cancelled { CycleEnd::Cancelled } else if failed { CycleEnd::Failed } else { CycleEnd::Settled }
}

/// The waiters of a cancelled cycle are told that the driver closed, and not what the cycle said.
pub(super) open spec fn answered(end: CycleEnd) -> bool { !(end is Cancelled) }

pub(super) open spec fn repeatable(end: CycleEnd) -> bool { end is Settled }

} // verus!

/// Signals coalesce until the next collection.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == 1usize))]
pub(super) fn signal_capacity() -> usize {
    1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (requests, requests)))]
pub(super) fn queue_and_permits(requests: usize) -> (usize, usize) {
    (requests, requests)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (enabled && end is Settled)))]
pub(super) fn take_signal(enabled: bool, end: CycleEnd) -> bool {
    enabled && may_repeat(end)
}

/// Whether a driver may hold `requests` waiters. One that holds none could never answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> requests > 0))]
pub(super) fn holds_waiters(requests: usize) -> bool {
    requests > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == ended(cancelled, failed)))]
pub(super) fn cycle_end(cancelled: bool, failed: bool) -> CycleEnd {
    if cancelled {
        CycleEnd::Cancelled
    } else if failed {
        CycleEnd::Failed
    } else {
        CycleEnd::Settled
    }
}

/// Whether the waiters get the result of the cycle.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == answered(end)))]
pub(super) fn answers(end: CycleEnd) -> bool {
    match end {
        CycleEnd::Cancelled => false,
        CycleEnd::Failed | CycleEnd::Settled => true,
    }
}

/// Whether another cycle may follow without a new wait. A failed one is not tried again before something asks for it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == repeatable(end)))]
pub(super) fn may_repeat(end: CycleEnd) -> bool {
    match end {
        CycleEnd::Settled => true,
        CycleEnd::Cancelled | CycleEnd::Failed => false,
    }
}

/// Whether something asked for a cycle while the last one ran.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !signalled && waiting == 0))]
pub(super) fn asked_again(signalled: bool, waiting: usize) -> bool {
    signalled || waiting > 0
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_cancelled_cycle_answers_nobody_and_only_a_settled_one_repeats() {
        let ends = [(true, true), (true, false), (false, true), (false, false)].map(|(cancelled, failed)| cycle_end(cancelled, failed));
        assert_eq!(ends.map(answers), [false, false, true, true]);
        assert_eq!(ends.map(may_repeat), [false, false, false, true]);
        assert!(asked_again(false, 1) && asked_again(true, 0) && !asked_again(false, 0));
    }
}
