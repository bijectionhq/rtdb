//! A session with a zone that its node doesn't know gets no wrong date and is not shut in.

use crate::zone_step::{Ground, ground};
use vstd::prelude::*;

verus! {

/// ZONE-WAY-OUT-1. Under an unknown zone, only a statement that sets one is evaluated, and it is.
fn only_the_way_out_is_open(sets_zone: bool) -> (evaluated: bool)
    ensures evaluated == sets_zone,
{
    !matches!(ground(false, sets_zone), Ground::Refused)
}

}
