//! A raise of the ceiling over a head.

use crate::stride::*;
use vstd::prelude::*;

verus! {

/// The ceiling that a raise for the lease `through` leaves on a head with the ceiling `held`.
pub fn a_raise_covers_the_lease_and_lowers_nothing(held: Option<u64>, through: u64) -> (left: u64)
    ensures
        through <= left,
        held matches Some(ceiling) ==> ceiling <= left,
{
    let asked = over(through);
    match reaches(held, asked) {
        Some(ceiling) => ceiling,
        None => asked,
    }
}

}
