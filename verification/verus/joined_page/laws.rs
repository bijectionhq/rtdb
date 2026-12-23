//! What the four modes have to do with each other.

use vstd::prelude::*;

use crate::joined_page::{JoinedMode, PartnerStored, given, joined, unpaired};

verus! {

/// A left row is in the semi join or in the anti join, and in one of them only.
pub proof fn semi_and_anti_share_the_left_rows<R>(left: int, partners: Seq<PartnerStored<R>>)
    ensures given(JoinedMode::Semi, left, partners).len() + given(JoinedMode::Anti, left, partners).len() == 1,
{
}

/// A left join gives what the inner join gives, and then the left rows that the anti join gives.
pub proof fn a_left_join_is_the_inner_and_the_anti_join<R>(left: int, partners: Seq<PartnerStored<R>>)
    ensures
        given(JoinedMode::Left, left, partners)
            == given(JoinedMode::Inner, left, partners) + given(JoinedMode::Anti, left, partners),
{
    assert(given(JoinedMode::Left, left, partners)
        =~= given(JoinedMode::Inner, left, partners) + given(JoinedMode::Anti, left, partners));
}

/// A left join leaves no left row out.
pub proof fn a_left_join_omits_nothing<R>(lefts: Seq<Seq<PartnerStored<R>>>)
    ensures unpaired(JoinedMode::Left, lefts) == 0, joined(JoinedMode::Left, lefts).len() >= lefts.len(),
    decreases lefts.len(),
{
    if lefts.len() > 0 {
        a_left_join_omits_nothing(lefts.drop_last());
        assert(given(JoinedMode::Left, lefts.len() - 1, lefts.last()).len() >= 1);
    }
}

}
