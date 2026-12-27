//! A chain gives no more than its narrowest link.

use vstd::prelude::*;

use crate::{narrowing_laws::{a_covered_extent_reaches_no_more, covering_chains}, rights::{Right, RightSet}, versions::RootVersions};

verus! {

/// One thing that a caller wants: `right` on the rows with `label` of the database `id`, born at `birth_key`, in `pool`.
pub struct Ask {
    pub pool: Seq<u8>,
    pub id: Seq<u8>,
    pub birth_key: Seq<u8>,
    pub label: Seq<u8>,
    pub right: Right,
}

/// CHAIN-4: a pool that has reached the join of two demands has reached both, so it can judge a chain of either.
fn a_joined_demand_is_both(seen: RootVersions, one: RootVersions, other: RootVersions) -> (out: bool)
    ensures out == (seen.reaches(one) && seen.reaches(other)),
{
    seen.reach(one.join(other))
}

}
