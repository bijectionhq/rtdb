//! Opaque journals and join pages.

use crate::journal_step;
use vstd::prelude::*;

verus! {

/// No two registrations share a domain, so one identity never names one installation twice.
proof fn registrations_keep_apart(one: journal_step::Registration, other: journal_step::Registration)
    ensures journal_step::domain_of(one) == journal_step::domain_of(other) ==> one == other,
{
}

/// A later checkpoint retires what was held, and no root brings it back.
proof fn a_retired_checkpoint_stays_retired(at: u64, through: u64, later: u64, same: bool, then: bool)
    requires through < later, !(journal_step::checkpoint_stands(at, through, same) is Excluded),
    ensures journal_step::checkpoint_stands(at, later, then) is Retired,
{
}

/// Of two different images, the root holds at most one, so one checkpoint alone is told as held.
proof fn a_held_checkpoint_is_the_root(at: u64, through: u64, same: bool)
    requires journal_step::checkpoint_stands(at, through, same) is Held,
    ensures at == through, same,
{
}

}
