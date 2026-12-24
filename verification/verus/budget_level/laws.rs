// A claim and its return leave every account as it was.

use crate::held::Account;
use crate::levels::{Pair, Reserve, give_beyond, give_both, take_beyond, take_both};
use vstd::prelude::*;

verus! {

/// LEVEL-1: whatever a budget and those above it answer to a claim, once it went back none of them shows it.
fn a_claim_comes_back_whole<R, A: Account<R>, B: Account<R>>(level: Pair<A, B>, bytes: usize) -> (out: Pair<A, B>)
    ensures out.first.taken() == level.first.taken(), out.last.taken() == level.last.taken(),
{
    let mut level = level;
    match take_both(&mut level.first, &mut level.last, bytes) {
        Ok(()) => { give_both::<R, A, B>(&mut level.first, &mut level.last, bytes); }
        Err(_) => {}
    }
    level
}

/// LEVEL-2: the same for an overdraft. Its parent and what it held beyond the parent together show nothing of the claim.
fn an_overdraft_gives_back_what_it_took<R, O: Account<R>, A: Account<R>, E: Reserve<R>>(
    own: O, above: A, beyond: E, bytes: usize,
) -> (out: (O, A, E))
    ensures
        out.0.taken() == own.taken(),
        out.1.taken() + out.2.taken() == above.taken() + beyond.taken(),
{
    let mut own = own;
    let mut above = above;
    let mut beyond = beyond;
    match take_beyond(&mut own, &mut above, &mut beyond, bytes) {
        Ok(()) => { give_beyond::<R, O, A, E>(&mut own, &mut above, &mut beyond, bytes); }
        Err(_) => {}
    }
    (own, above, beyond)
}

}
