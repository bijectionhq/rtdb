//! What a Suspend that withdraws a pending Resume leaves.
//!
//! A pending Resume has no seated writer, because the write that seats one completes the Resume. So nobody has served under it.
//! `verification/verus/pending_resume` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What an order that ends a pending Resume leaves in its place. Nobody has read or written under it.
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

/// What a Suspend that names `epoch` does to a pending Resume of a suspension that names `held_epoch`, over a standing whose
/// last writer has the epoch `head_epoch`. `same_key`: both name the same retry key. `repeats`: it is the very order that began the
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
