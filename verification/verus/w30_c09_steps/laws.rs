//! Composition laws for the decisions of family writer registers and turns.

use crate::transaction_w30_step::FamilyChange;
use crate::{scoped_head_w30_step, transaction_w30_step};
use vstd::prelude::*;

verus! {

/// What a turn owes does not depend on the order of its two edits.
proof fn owed_changes_commute(one: FamilyChange, other: FamilyChange)
    ensures
        transaction_w30_step::wider(Some(one), other) == transaction_w30_step::wider(Some(other), one),
{
}

/// No later edit cancels or narrows an obligation to publish.
proof fn no_edit_narrows_an_obligation(held: FamilyChange, next: FamilyChange, last: FamilyChange)
    ensures
        transaction_w30_step::width(
            transaction_w30_step::wider(Some(transaction_w30_step::wider(Some(held), next)), last),
        ) >= transaction_w30_step::width(held),
{
}

}
