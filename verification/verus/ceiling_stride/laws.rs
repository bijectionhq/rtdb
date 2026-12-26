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
    match plan(held, asked) {
        Change::Keep(ceiling) => ceiling,
        Change::Write(next) => next,
    }
}

/// A successful readback of either branch leaves a retry with nothing to write.
pub fn a_landed_raise_needs_no_second_write(held: Option<u64>, asked: u64) {
    let stored = match plan(held, asked) {
        Change::Keep(current) => current,
        Change::Write(value) => value,
    };
    let confirmed = reaches(Some(stored), asked);
    assert(confirmed == Some(stored));
    let retry = plan(confirmed, asked);
    assert(retry == Change::Keep(stored));
}

/// A head that can still grant a raise cannot be the final bound a successor uses.
pub fn a_successor_needs_a_final_ceiling(ended: bool) {
    let raises = permits(Access::Raise, ended);
    let succeeds = permits(Access::Successor, ended);
    assert(succeeds == ended);
    assert(succeeds == !raises);
}

}
