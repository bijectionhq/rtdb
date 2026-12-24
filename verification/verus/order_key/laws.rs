// The families of the keys, and what a key shows of itself.

use crate::key::{OrderKey, buffer_of, is_date, one_family, place_of, rank_of};
use vstd::prelude::*;

verus! {

// LAW: two keys have one rank exactly when the total order compares them within a family, so its last arm is never reached.
pub proof fn one_rank_is_one_family(left: OrderKey<'_>, right: OrderKey<'_>)
    ensures rank_of(left) == rank_of(right) <==> one_family(left, right),
{
}

// LAW: a key has a place in time exactly when it is a date or a time, and then it has no bytes to compare.
pub proof fn only_dates_have_a_place(key: OrderKey<'_>)
    ensures
        place_of(key) is Some <==> is_date(key),
        place_of(key) is Some ==> buffer_of(key) is None,
{
}

}
