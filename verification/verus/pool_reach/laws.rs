// What follows for two databases and for a stranger.

use vstd::prelude::*;

use crate::reach_step::*;

verus! {

/// POOL-REACH-1: one name serves one database. Two that bore it are never both read through it.
fn one_name_reads_one_database(first: u128, second: u128, served: Option<u128>)
    requires first != second,
{
    let both = serves_here(first, Placed::Name(served)) && serves_here(second, Placed::Name(served));
    assert(!both);
}

/// POOL-REACH-2: what else is known of a caller does not help it past a capability that does not cover the database.
fn no_audience_makes_up_for_the_capability(hidden: bool, admitted: bool) {
    let hears = may_hear(hidden, admitted, Some(false));
    assert(!hears);
}

}
