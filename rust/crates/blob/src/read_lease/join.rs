//! Which of two leases on one clock a joined lease keeps. Verus area `lease_join`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where a lease ends on the two readings of its clock, in nanoseconds. A host suspend stops the ticks and not the count.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
pub(super) struct Ends {
    /// On the ticks, from a start that both leases share.
    pub(super) ticks: u128,
    /// On the count that goes on through a suspend, where the clock had one when the lease began.
    pub(super) counted: Option<u128>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub(super) enum Join {
    /// The lease that is held never ends after the other one.
    Keep,
    /// The other lease never ends after the one that is held.
    Take,
    /// Either can end first, so both stay.
    Both,
}

#[cfg(verus_keep_ghost)]
verus! {

impl Ends {
    /// What is left when the clock reads `ticks` and `counted`. A count that the lease began with and that is lost leaves nothing.
    pub(super) open spec fn left(self, ticks: nat, counted: Option<nat>) -> int {
        let by_ticks = if ticks < self.ticks { self.ticks - ticks } else { 0 };
        match (self.counted, counted) {
            (None, _) => by_ticks,
            (Some(_), None) => 0,
            (Some(end), Some(now)) => {
                let by_count = if now < end { end - now } else { 0 };
                if by_count < by_ticks { by_count } else { by_ticks }
            },
        }
    }

    /// No reading of the clock leaves this lease more than `other`.
    pub(super) open spec fn within(self, other: Self) -> bool {
        forall|ticks: nat, counted: Option<nat>| #[trigger] self.left(ticks, counted) <= other.left(ticks, counted)
    }

    pub(super) open spec fn ends_first(self, other: Self) -> bool {
        self.ticks <= other.ticks
            && (other.counted matches Some(theirs) ==> (self.counted matches Some(ours) && ours <= theirs))
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Ends {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.ends_first(*other), out ==> self.within(*other)))]
    fn covers(&self, other: &Self) -> bool {
        #[cfg(verus_keep_ghost)]
        proof! {
            if self.ends_first(*other) {
                assert forall|ticks: nat, counted: Option<nat>|
                    #[trigger] self.left(ticks, counted) <= other.left(ticks, counted) by {}
            }
        }
        self.ticks <= other.ticks
            && match (self.counted, other.counted) {
                (_, None) => true,
                (None, Some(_)) => false,
                (Some(ours), Some(theirs)) => ours <= theirs,
            }
    }
}

/// Which lease stays where `held` is joined with `other`. It compares where the two end and not what is left of them, because
/// two readings of a clock are taken at two times.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Keep ==> held.within(*other),
    out is Take ==> other.within(*held),
    out is Both ==> !held.ends_first(*other) && !other.ends_first(*held),
))]
pub(super) fn join(held: &Ends, other: &Ends) -> Join {
    if held.covers(other) {
        Join::Keep
    } else if other.covers(held) {
        Join::Take
    } else {
        Join::Both
    }
}
