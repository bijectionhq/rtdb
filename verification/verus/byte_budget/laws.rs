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

/// Count the original holders' releases independently of how the reserve pays them.
#[verifier::opaque]
spec fn released_prefix(drops: Seq<usize>, end: int) -> int
    decreases end,
{
    if end <= 0 || end > drops.len() { 0 }
    else { released_prefix(drops, end - 1) + drops[end - 1] }
}

proof fn prefix_fits(drops: Seq<usize>, end: int)
    requires 0 <= end <= drops.len(),
    ensures released_prefix(drops, end) <= released_prefix(drops, drops.len() as int),
    decreases drops.len() - end,
{
    reveal(released_prefix);
    if end < drops.len() {
        assert(released_prefix(drops, end + 1) == released_prefix(drops, end) + drops[end]);
        prefix_fits(drops, end + 1);
    }
}

/// Before the pending claim reaches its counter, any number of other holders may release.
/// The reserve can pay even a release originally funded entirely by the parent.
/// Once the pending claim is cancelled, the final distribution depends only on the total released.
fn rollback_after_releases<T>(
    funded: usize, beyond: usize, pending: usize, drops: &[usize],
    turn: Option<T>, available: Option<T>, waited: bool,
) -> (out: (usize, usize, Option<T>, bool))
    requires
        released_prefix(drops@, drops@.len() as int) <= funded + beyond,
        (waited || beyond > 0) ==> turn is Some,
    ensures
        out.3 <==> beyond + pending <= usize::MAX && ((turn is Some) || (available is Some)),
        out.0 <= funded,
        out.0 + out.1 + released_prefix(drops@, drops@.len() as int) == funded + beyond,
        out.1 == if released_prefix(drops@, drops@.len() as int) < beyond {
            beyond - released_prefix(drops@, drops@.len() as int)
        } else { 0 },
        out.2 == if waited || out.1 > 0 || (!out.3 && drops@.len() == 0) { turn } else { None },
{
    let mut parent = funded;
    let mut balance = beyond;
    let mut permit = turn;
    let candidate = if needs_turn(balance, pending, permit.is_some()) { available } else { None };
    let charged = hold(&mut balance, pending, &mut permit, candidate).is_ok();
    let ghost initial = balance;
    let ghost owned = permit;
    assert(released_prefix(drops@, 0) == 0) by { reveal(released_prefix); }
    let mut index = 0usize;
    while index < drops.len()
        invariant
            index <= drops@.len(),
            released_prefix(drops@, drops@.len() as int) <= funded + beyond,
            charged <==> beyond + pending <= usize::MAX && ((turn is Some) || (available is Some)),
            initial == beyond + if charged { pending as int } else { 0 },
            charged ==> owned is Some,
            (waited || beyond > 0 || !charged) ==> owned == turn,
            parent <= funded,
            0 <= released_prefix(drops@, index as int),
            parent + balance + released_prefix(drops@, index as int) == funded + initial,
            balance == if released_prefix(drops@, index as int) < initial {
                initial - released_prefix(drops@, index as int)
            } else { 0 },
            permit == if index == 0 || waited || balance > 0 { owned } else { None },
        decreases drops@.len() - index,
    {
        proof {
            reveal(released_prefix);
            prefix_fits(drops@, index + 1);
            assert(released_prefix(drops@, index + 1)
                == released_prefix(drops@, index as int) + drops@[index as int]);
        }
        let bytes = drops[index];
        let paid = repay(&mut balance, bytes, &mut permit, waited);
        parent -= bytes - paid;
        index += 1;
    }
    if charged {
        let refund = repay(&mut balance, pending, &mut permit, waited);
        parent -= pending - refund;
    }
    (parent, balance, permit, charged)
}

/// Two claims can pass the same early limit check before either reaches its own counter.
/// The second sees the first charge if it succeeded and can reuse its permit.
/// The original holders release while the claims are pending, then the claims unwind in reverse order.
fn overlapping_overdraft_claims<T>(
    funded: usize, beyond: usize, first: usize, second: usize, drops: &[usize],
    turn: Option<T>, first_available: Option<T>, second_available: Option<T>, waited: bool,
) -> (out: (usize, usize, Option<T>, bool, bool))
    requires
        released_prefix(drops@, drops@.len() as int) <= funded + beyond,
        (waited || beyond > 0) ==> turn is Some,
    ensures
        out.3 <==> beyond + first <= usize::MAX && ((turn is Some) || (first_available is Some)),
        out.4 == if out.3 {
            beyond + first + second <= usize::MAX
        } else {
            beyond + second <= usize::MAX && ((turn is Some) || (second_available is Some))
        },
        out.0 <= funded,
        out.0 + out.1 + released_prefix(drops@, drops@.len() as int) == funded + beyond,
        out.1 == if released_prefix(drops@, drops@.len() as int) < beyond {
            beyond - released_prefix(drops@, drops@.len() as int)
        } else { 0 },
        out.2 == if waited || out.1 > 0 || (!out.3 && !out.4 && drops@.len() == 0) { turn } else { None },
{
    let mut reserve = beyond;
    let mut permit = turn;
    let candidate = if needs_turn(reserve, first, permit.is_some()) { first_available } else { None };
    let earlier = hold(&mut reserve, first, &mut permit, candidate).is_ok();
    proof {
        assert(released_prefix(drops@, 0) == 0) by { reveal(released_prefix); }
        prefix_fits(drops@, 0);
    }
    let (mut parent, mut balance, mut retained, later) =
        rollback_after_releases(funded, reserve, second, drops, permit, second_available, waited);
    if earlier {
        let cancelled = repay(&mut balance, first, &mut retained, waited);
        parent -= first - cancelled;
    }
    (parent, balance, retained, earlier, later)
}

/// Two adjacent repayments can include either holder releases or cancellations.
/// The sum need not fit in a machine word, so return each shortfall to the parent separately.
fn repay_pair<T>(
    funded: usize, beyond: usize, a: usize, b: usize, turn: Option<T>, waited: bool,
) -> (out: (usize, usize, Option<T>))
    requires a + b <= funded + beyond,
    ensures
        out.0 + out.1 + a + b == funded + beyond,
        out.0 <= funded,
        out.1 == if a + b < beyond { beyond - a - b } else { 0 },
        out.2 == if waited || a + b < beyond { turn } else { None },
{
    let mut excess = beyond;
    let mut permit = turn;
    let first_paid = repay(&mut excess, a, &mut permit, waited);
    let parent = funded - (a - first_paid);
    let next_paid = repay(&mut excess, b, &mut permit, waited);
    (parent - (b - next_paid), excess, permit)
}

/// Compare the permit itself as well as both balances after swapping the operations.
fn adjacent_repayments_commute<T>(
    funded: usize, beyond: usize, a: usize, b: usize, left: Option<T>, right: Option<T>, waited: bool,
)
    requires a + b <= funded + beyond, left == right,
{
    let ab = repay_pair(funded, beyond, a, b, left, waited);
    let ba = repay_pair(funded, beyond, b, a, right, waited);
    assert(ab == ba);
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
