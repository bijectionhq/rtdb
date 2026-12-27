//! Composition laws for the decisions of an embedded database, its family journal and the size of its snapshot.

use vstd::prelude::*;

verus! {



/// The kinds that are not served fall into two answers, and only one of them says that the kind belongs here.
proof fn only_a_missing_kind_can_still_arrive(capability: capability_step::Capability)
    requires !(capability_step::served(capability) is Present),
    ensures
        capability_step::served(capability) is Missing <==> capability is MaintainedView,
        capability_step::served(capability) is OutOfScope <==> capability is Restore,
{
}


        journal_w32_step::placed(journal_w32_step::replacing(kind), follows, suffix, next, base)
            == (Placement::Stands { replaces: true }),
{
}


{
}

/// Two charges leave what one charge of both would.
proof fn charges_add_up(left: Option<usize>, one: usize, other: usize)
    requires one + other <= usize::MAX,
    ensures
        snapshot_w32_step::left_after(snapshot_w32_step::left_after(left, one), other)
            == snapshot_w32_step::left_after(left, (one + other) as usize),
{
}

/// No charge, however small, brings back an allowance that was exceeded.
proof fn an_exceeded_allowance_stays_exceeded(bytes: usize, over: usize, later: usize)
    requires over > bytes,
    ensures snapshot_w32_step::left_after(snapshot_w32_step::left_after(Some(bytes), over), later) is None,
{
}

/// The size that is kept for an entry is what a later count charges for it.
proof fn what_was_charged_is_what_was_spent(before: usize, length: usize)
    requires length <= before,
    ensures snapshot_w32_step::taken(before, snapshot_w32_step::left_after(Some(before), length)) == Some(length),
{
}

}
