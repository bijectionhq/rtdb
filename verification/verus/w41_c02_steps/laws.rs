//! Composition laws for the steps of births, IAM sections, submissions, parked heads, data pages, names and duties.

use crate::{
    due_w41_step, iam_w41_step, keyed_page_w41_step, operator_w41_step, root_objects_w41_step, seal_evidence_w41_step,
    submit_w41_step, trust_roots_w41_step,
};
use vstd::prelude::*;

verus! {

/// A program that reads only the word takes no other birth for a signed one.
proof fn only_a_signed_birth_answers_signed(told: operator_w41_step::Told)
    ensures operator_w41_step::told_word(told) == "signed"@ ==> told is Signed,
{
    reveal_strlit("signed");
    reveal_strlit("unsigned");
    reveal_strlit("never_born");
    reveal_strlit("unreadable");
    assert("signed"@[0] == 's');
    match told {
        operator_w41_step::Told::Signed => {}
        operator_w41_step::Told::Unsigned => { assert("unsigned"@[0] == 'u'); }
        operator_w41_step::Told::NeverBorn => { assert("never_born"@[0] == 'n'); }
        operator_w41_step::Told::Unreadable => { assert("unreadable"@[0] == 'u'); }
    }
}

/// Every section of the cell root has a slot among the eight that are asked for, and no two share one.
proof fn sections_have_slots_of_their_own(section: iam_w41_step::CellSection, other: iam_w41_step::CellSection)
    ensures
        0 <= iam_w41_step::place(section) < 8,
        iam_w41_step::place(section) == iam_w41_step::place(other) ==> section == other,
{
}

/// No fence is dropped on the way to the wire, and only a submission of the routed log is carried.
proof fn a_fence_is_never_carried(same_log: bool, fenced: bool)
    ensures submit_w41_step::bound_as(same_log, fenced) is Carried ==> same_log && !fenced,
{
}


/// A birth that a published root replaces is never ranked as a published root itself. Only the birth of an empty database reads none.
proof fn an_inherited_birth_is_ranked_as_a_birth(content: root_objects_w41_step::Content)
    ensures
        root_objects_w41_step::reads_another(content) ==> root_objects_w41_step::is_birth(content),
        root_objects_w41_step::is_birth(content) && !root_objects_w41_step::reads_another(content) ==> content is Empty,
{
}

/// A longer key never makes a page smaller.
proof fn a_longer_key_takes_no_less(own: usize, min: usize, max: usize, longer: usize)
    requires max <= longer,
    ensures keyed_page_w41_step::capped(own + min + max) <= keyed_page_w41_step::capped(own + min + longer),
{
}

/// A leaf that covers neither the cell nor one database binds no name.
proof fn a_leaf_over_ranges_binds_no_name()
    ensures !trust_roots_w41_step::may_bind(false, None),
{
}

{
}

}
