//! What the members of a collection say of a position together.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use crate::predicates::Classification;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the classification in one member asks of the collection.
pub(crate) enum MemberAsks {
    /// The position is in the union, whatever the other members say.
    Settles,
    Passes,
    /// The boundary of this member may be inside another one.
    Refines,
    /// A member has no answer at a known accuracy.
    Refuses,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn asking(one: Classification) -> MemberAsks {
    match one {
        Classification::Inside => MemberAsks::Settles,
        Classification::Outside => MemberAsks::Passes,
        Classification::Uncertain => MemberAsks::Refines,
        Classification::Unknown => MemberAsks::Refuses,
    }
}

pub(crate) open spec fn traces(found: Classification, uncertain: int) -> bool { !(found is Inside) && uncertain > 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == asking(one)))]
pub(crate) fn member_asks(one: Classification) -> MemberAsks {
    match one {
        Classification::Inside => MemberAsks::Settles,
        Classification::Outside => MemberAsks::Passes,
        Classification::Uncertain => MemberAsks::Refines,
        Classification::Unknown => MemberAsks::Refuses,
    }
}

/// Whether the boundary of the union has to be traced. The boundary of a single uncertain member is that of the union as
/// far as the position can tell.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> traces(found, uncertain as int)))]
pub(crate) fn traces_union(found: Classification, uncertain: usize) -> bool {
    match found {
        Classification::Inside => false,
        _ => uncertain >= 2,
    }
}
