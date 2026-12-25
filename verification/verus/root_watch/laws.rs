use vstd::prelude::*;

use crate::capability::RootVersions;
use crate::root_watch::{Last, Sampled, carried, judged, left, offered, told_of};

verus! {

/// Once the node was told of a version, no set behind it is taken, however late the read of that set comes back. So a root
/// that was ended signs nothing here from then on.
fn a_superseded_set_is_never_taken(required: RootVersions, told: RootVersions, late: RootVersions, last: Option<Last>)
    requires !late.reaches(told),
{
    let needs = match told_of(required, told) { Some(next) => next, None => required };
    let found = offered(needs, late, last);
    assert(found is Ignored);
}

/// What the registers hold now is taken, so a root that stands can be used: the first read of all, and a later version of
/// the same place.
fn what_the_registers_hold_is_taken(required: RootVersions, read: RootVersions, last: Option<Last>)
    requires
        read.reaches(required),
        last matches Some(held) ==> held.same_place && (held.versions != read || held.same_content),
{
    let found = offered(required, read, last);
    assert(found is Taken);
}

/// A proof that has ended at one judgment has ended at each later one, whatever the wall clock says then.
fn a_proof_that_ended_stays_ended(expires: i64, first: i64, since: u64, wall: i64)
    requires first >= expires,
{
    let later = judged(wall, Some(Sampled { wall: first, since }));
    let lasts = left(expires, later.at);
    assert(later.at >= first);
    assert(lasts is None);
}

} // verus!
