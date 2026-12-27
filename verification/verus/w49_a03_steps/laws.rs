//! Only missing heads and retired reservations turn a refusal into an empty feed read.

use crate::feed_standing_w49_step::no_head;
use vstd::prelude::*;

verus! {

proof fn absence_has_one_cause(not_found: bool, retired_unborn: bool)
    requires !(not_found && retired_unborn), no_head(not_found, retired_unborn),
    ensures not_found != retired_unborn,
{
}

proof fn ordinary_refusal_is_propagated(not_found: bool, retired_unborn: bool)
    requires !not_found, !retired_unborn,
    ensures !no_head(not_found, retired_unborn),
{
}

}
