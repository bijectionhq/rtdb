//! A table that cannot be read stops the writes to itself, and to no other table once the rest of the removal is in time.

use super::erasure_stage_step::{ErasureStage, refused_alone, stage_after};
use vstd::prelude::*;

verus! {

/// ERASURE-STAGE-1: however long a table stays unread, the refusal of every write ends with the first evaluation that finds in time
/// what could be read. Of the unread table alone the writes stay refused.
fn an_unread_table_refuses_no_write_to_another(before: ErasureStage, refused: bool) -> (out: (ErasureStage, bool, bool))
    requires before is Throttled,
    ensures !(out.0 is Throttled), out.1, !out.2,
{
    let after = stage_after(before, true, false);
    (after, refused_alone(before, after, refused, true), refused_alone(before, after, refused, false))
}

/// ERASURE-STAGE-2: a table that was left refused stays so through each evaluation that is in time and cannot read it, and is
/// taken again by the first that reads it.
fn an_unread_table_stays_refused_until_it_is_read(unread: bool, others_read: bool) -> (out: bool)
    ensures out == unread,
{
    let before = ErasureStage::Reprioritized;
    let after = stage_after(before, true, others_read && !unread);
    refused_alone(before, after, true, unread)
}

/// ERASURE-STAGE-3: no database is refused its writes by the first evaluation that finds it late, and one that was late is not
/// said to be on track while a table is unread.
fn late_is_first_met_by_order_and_forgotten_only_when_all_is_read(all_read: bool) -> (out: (ErasureStage, ErasureStage))
    ensures out.0 is Reprioritized, out.1 is OnTrack ==> all_read,
{
    let late = stage_after(ErasureStage::OnTrack, false, all_read);
    (late, stage_after(late, true, all_read))
}

}
