//! A prefix listing can reserve the last deletion for only one exact version.
use crate::versions_w51_step::{Placement, position_for, selected};
use vstd::prelude::*;

verus! {

proof fn last_deletion_requires_a_fresh_exact_version(
    in_prefix: bool, exact: bool, fresh: bool, latest: Option<bool>, has_current: bool,
)
    ensures
        (selected(in_prefix, exact, fresh) == Ok(true) && position_for(latest, has_current) == Placement::Current)
            <==> (in_prefix && exact && fresh && latest == Some(true) && !has_current),
{
}

proof fn after_reserving_current(in_prefix: bool, exact: bool, fresh: bool, latest: Option<bool>)
    requires selected(in_prefix, exact, fresh) == Ok(true),
    ensures
        in_prefix && exact && fresh,
        position_for(latest, true) == if latest == Some(true) { Placement::DuplicateCurrent } else { Placement::Older },
{
}

proof fn repeated_neighbors_are_invalid()
    ensures
        selected(true, false, true) == Ok(false),
        selected(true, false, false) == Err(()),
{
}

}
