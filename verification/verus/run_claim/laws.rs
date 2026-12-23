use crate::production::{Claim, claims};
use vstd::prelude::*;

verus! {

/// LAW: an event that the run holds is never left to another run, so a rebuild that is not refused drops none.
pub fn a_held_event_is_owned_or_refused(unclaimed: bool, same: bool)
{
    let out = claims(true, unclaimed, same);
    assert(!(out is Elsewhere));
}

/// LAW: a second showing of one event is refused, whatever it shows, so no entry of the run is emitted twice.
pub fn a_claimed_event_is_not_claimed_again(same: bool)
{
    let out = claims(true, false, same);
    assert(out is Refused);
}

/// LAW: an event that the run does not hold emits nothing and refuses nothing.
pub fn an_event_of_another_run_is_left(unclaimed: bool, same: bool)
{
    let out = claims(false, unclaimed, same);
    assert(out is Elsewhere);
}

}
