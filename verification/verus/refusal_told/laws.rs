// How often a person hears of one trouble.

use vstd::prelude::*;

use crate::refusal_step::*;

verus! {

/// REFUSAL-TOLD-1: a person is told of one trouble at most once an hour.
fn an_hour_lies_between_two_tellings(standing: Option<Refused>, now: u64, later: u64) {
    let (first, told) = Refused::again(standing, now);
    let (_, told_again) = Refused::again(Some(first), later);
    assert(told && told_again ==> later - now >= TOLD_EVERY);
}

/// REFUSAL-TOLD-2: a trouble that lasts is told, at the first refusal after an hour without a word.
fn a_lasting_trouble_is_told(standing: Refused, now: u64)
    requires
        now - standing.last < FORGOTTEN_AFTER,
        standing.told is None,
        now - standing.since >= TOLD_EVERY,
{
    let (_, told) = Refused::again(Some(standing), now);
    assert(told);
}

}
