//! What is left to do of a Resume that the head has recorded, and what a Suspend that withdraws it leaves.
//!
//! A Resume writes the head three times: it selects, seats and completes, at three versions in a row. Whoever finds a
//! selected one goes on from the head that stands, so a lost reply or a caller that left ends in the same successor.
//! `verification/verus/pending_resume` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Left {
    /// The selection stands over the parked head, and no successor is seated.
    Seat,
    /// The selected successor is seated.
    Complete,
    /// The head is neither. Nothing is written over it.
    Unsettled,
}

/// The next write of a Resume that selected `successor_epoch` in the head of version `selected_at`. The head stands at
/// `version` with the writer epoch `writer_epoch`, and `hot` says that a writer is seated there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Seat <==> version == selected_at,
    out is Complete <==> version != selected_at && version == successor_epoch && writer_epoch == successor_epoch && hot,
))]
pub(super) fn left(selected_at: u64, successor_epoch: u64, version: u64, writer_epoch: u64, hot: bool) -> Left {
    if version == selected_at {
        Left::Seat
    } else if version == successor_epoch && writer_epoch == successor_epoch && hot {
        Left::Complete
    } else {
        Left::Unsettled
    }
}

/// What an order that ends a pending Resume leaves in its place. Nobody has read or written at the selected epoch.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Withdrawal {
    /// The Resume stands. The order may be older than it.
    Pending,
    /// The suspension that the Resume selected stands again under its own name.
    GivenBack,
    /// The Suspend that withdraws the Resume names the suspension from now on.
    TakenOver,
}

/// What a Suspend that names `epoch` does to a pending Resume of a suspension that names `held_epoch`, over a head of the
/// writer epoch `head_epoch`. `same_key`: both name the same retry key. `repeats`: it is the very order that began the
/// suspension. `rebuild`: Control orders it for a fence rebuild, whose key is the same each time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is TakenOver <==> !repeats && held_epoch <= epoch && epoch <= head_epoch && !(epoch == held_epoch && same_key),
    out is GivenBack <==> repeats && rebuild,
))]
pub(super) fn withdrawal(
    repeats: bool, rebuild: bool, same_key: bool, epoch: u64, held_epoch: u64, head_epoch: u64,
) -> Withdrawal {
    if repeats {
        return if rebuild { Withdrawal::GivenBack } else { Withdrawal::Pending };
    }
    if epoch < held_epoch || epoch > head_epoch || (epoch == held_epoch && same_key) {
        Withdrawal::Pending
    } else {
        Withdrawal::TakenOver
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_suspend_with_a_name_of_its_own_takes_a_suspension_over() {
        assert_eq!(withdrawal(false, false, false, 12, 12, 12), Withdrawal::TakenOver);
        assert_eq!(withdrawal(false, false, true, 13, 12, 13), Withdrawal::TakenOver);
        assert_eq!(withdrawal(false, false, true, 12, 12, 13), Withdrawal::Pending, "the withdrawn Resume names this key and epoch");
        assert_eq!(withdrawal(false, false, false, 11, 12, 13), Withdrawal::Pending);
        assert_eq!(withdrawal(false, false, false, 14, 12, 13), Withdrawal::Pending);
        assert_eq!(withdrawal(true, false, true, 12, 12, 13), Withdrawal::Pending, "a late copy of the first Suspend withdraws nothing");
        assert_eq!(withdrawal(true, true, true, 12, 12, 13), Withdrawal::GivenBack);
    }
}
