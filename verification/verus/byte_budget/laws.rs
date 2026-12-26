use crate::overdraft::{charge, release};
use vstd::prelude::*;

verus! {

/// A claim refused after taking the reserve returns exactly its increment.
/// A claim too large for the reserve leaves the balance alone.
fn rolling_back_an_excess_restores_the_balance(beyond: usize, bytes: usize, waited: bool) -> (out: usize)
    ensures out == beyond,
{
    match charge(beyond, bytes) {
        None => beyond,
        Some(total) => {
            let (_, left, _) = release(total, bytes, waited);
            left
        }
    }
}

/// An overdraft holds `funded` bytes of its parent's room and `beyond` bytes more. A release of `bytes` leaves exactly the rest
/// of both, and the parent gets back no byte that it did not give.
fn the_parent_gets_back_what_it_gave(funded: usize, beyond: usize, bytes: usize) -> (out: (usize, usize))
    requires bytes <= funded + beyond,
    ensures
        out.0 <= funded, out.1 <= beyond,
        out.0 + out.1 == funded + beyond - bytes,
{
    let (paid, left, _) = release(beyond, bytes, false);
    (funded - (bytes - paid), left)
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
    let (_, left, keep) = release(mine, bytes, waited);
    (left, keep)
}

}
