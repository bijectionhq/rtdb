//! What a head that was written down says to whoever parked it or raised its floor.

use crate::{contract::Law, drain_run::*, root_basis::flushed};
use vstd::prelude::*;

verus! {

/// Whoever is told of a park finds a root in the log that was cut when no row was left outside of a file, and it is that root.
proof fn a_park_loses_no_row<R, E>(at: u64, root: Option<R>)
    requires <DrainRun<R> as Law<Ask, Told<R, E>, Result<(u64, Option<R>), Refusal<E>>>>::meets(Why::Park, Ok((at, root))),
    ensures
        published(at),
        exists|head: crate::root_basis::ParkedHead| #[trigger] stood(head) && flushed(head),
        !unowned(at),
        root matches Some(root) && names(at, root),
{
    let head = choose|head: crate::root_basis::ParkedHead| #[trigger] stood(head) && whole(head);
    assert(stood(head) && flushed(head));
}

/// What a raised floor lets go is collected later, also if the collection of this run fails.
proof fn a_raised_floor_leaves_its_collection_due<R, E>(at: u64, root: Option<R>)
    requires <DrainRun<R> as Law<Ask, Told<R, E>, Result<(u64, Option<R>), Refusal<E>>>>::meets(Why::Floor, Ok((at, root))),
    ensures published(at), armed(at), dropped(at),
{
}

}
