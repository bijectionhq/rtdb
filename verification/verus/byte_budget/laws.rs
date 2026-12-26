use crate::overdraft::{keeps_turn, repaid};
use vstd::prelude::*;

verus! {

/// An overdraft holds `funded` bytes of its parent's room and `beyond` bytes more. A release of `bytes` leaves exactly the rest
/// of both, and the parent gets back no byte that it did not give.
fn the_parent_gets_back_what_it_gave(funded: usize, beyond: usize, bytes: usize) -> (out: (usize, usize))
    requires bytes <= funded + beyond,
    ensures
        out.0 <= funded, out.1 <= beyond,
        out.0 + out.1 == funded + beyond - bytes,
{
    let paid = repaid(beyond, bytes);
    (funded - (bytes - paid), beyond - paid)
}

/// The overdraft that has the turn holds `mine` bytes beyond the budget, and `others` is what all others hold there. After it
/// releases `bytes` either it still has the turn or nobody holds a byte beyond the budget, so the next one starts alone.
fn one_overdraft_at_a_time_goes_beyond(mine: usize, others: usize, bytes: usize, waited: bool) -> (out: (usize, bool))
    requires others == 0,
    ensures
        out.0 <= mine,
        !out.1 ==> out.0 + others == 0,
        bytes >= mine && !waited ==> !out.1,
        waited ==> out.1,
{
    let left = mine - repaid(mine, bytes);
    (left, keeps_turn(left, waited))
}

}
