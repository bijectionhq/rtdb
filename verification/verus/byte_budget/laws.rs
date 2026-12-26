use crate::overdraft::{hold, needs_turn, release, repay};
use vstd::prelude::*;

verus! {

/// A claim refused after taking the reserve returns exactly its increment.
/// A claim too large for the reserve leaves the balance alone.
fn rolling_back_an_excess_restores_the_balance<T>(
    beyond: usize, bytes: usize, turn: Option<T>, available: Option<T>, waited: bool,
) -> (out: (usize, Option<T>))
    ensures
        out.0 == beyond,
        beyond + bytes > usize::MAX ==> out.1 == turn,
        beyond + bytes <= usize::MAX && (waited || beyond > 0) && turn != None ==> out.1 == turn,
        beyond + bytes <= usize::MAX && (waited || beyond > 0) && turn == None ==> out.1 == available,
        beyond + bytes <= usize::MAX && !waited && beyond == 0 ==> out.1 == None,
{
    let mut balance = beyond;
    let mut permit = turn;
    let acquired = if needs_turn(balance, bytes, permit.is_some()) { available } else { None };
    if hold(&mut balance, bytes, &mut permit, acquired).is_ok() {
        let _ = repay(&mut balance, bytes, &mut permit, waited);
    }
    (balance, permit)
}

/// A pending claim takes the reserve before its level counts it.
/// A release by another holder can spend some of that reserve first.
/// Cancelling the claim must then return the shortfall to the parent.
/// The result equals the intervening release alone, including ownership of the turn.
fn rollback_after_release<T>(
    funded: usize, beyond: usize, pending: usize, dropped: usize,
    turn: Option<T>, available: Option<T>, waited: bool,
) -> (out: (usize, usize, Option<T>, bool))
    requires
        dropped <= funded + beyond,
        (waited || beyond > 0) ==> turn is Some,
    ensures
        out.3 <==> beyond + pending <= usize::MAX && ((turn is Some) || (available is Some)),
        out.0 + out.1 == funded + beyond - dropped,
        out.0 <= funded,
        out.1 == if dropped < beyond { beyond - dropped } else { 0 },
        out.2 == if waited || dropped < beyond { turn } else { None },
{
    let mut excess = beyond;
    let mut permit = turn;
    let acquired = if needs_turn(excess, pending, permit.is_some()) { available } else { None };
    let charged = hold(&mut excess, pending, &mut permit, acquired).is_ok();
    let released = repay(&mut excess, dropped, &mut permit, waited);
    let mut parent = funded - (dropped - released);
    if charged {
        let cancelled = repay(&mut excess, pending, &mut permit, waited);
        parent -= pending - cancelled;
    }
    (parent, excess, permit, charged)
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
