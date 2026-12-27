//! Consequences of admitting evidence at a removal, retirement, read or feed boundary.

use crate::disposal_w50_step::parent_field;
use crate::reach_w50_step::interned;
use crate::read_w50_step::covered;
use crate::removal_w50_step::{in_register, walk_required};
use vstd::prelude::*;

verus! {

proof fn required_walk_cannot_start_without_an_interned_member(known: bool, unsettled: bool, id: u64)
    requires walk_required(known, unsettled),
    ensures known && !unsettled && !interned(id, 0),
{
}

proof fn publication_requires_a_coordinate_and_a_positive_lookup(membership: Option<bool>)
    requires in_register(membership),
    ensures membership == Some(true),
{
}

proof fn a_named_root_database_differs_from_an_omitted_parent()
    ensures parent_field::<u128>(true, None) != parent_field::<u128>(false, None),
{
}

proof fn a_covered_erase_stays_covered_at_a_later_cut(version: Option<u64>, at: u64, later: u64)
    requires covered(version, at), at <= later,
    ensures covered(version, later), !covered(None, later),
{
}

proof fn a_quiet_roster_and_one_answer_preserve_progress<T>(
    owed: bool, joined: bool, left: bool, more: bool, refusal: Option<T>,
)
    requires !wake(owed, joined, left),
    ensures
        !owed && !joined && !left,
        round(false, true, more, refusal) == Ok::<WaitRound, T>(WaitRound::Continue { more }),
        round(true, true, more, refusal) == Ok::<WaitRound, T>(WaitRound::Due),
{
}

}
