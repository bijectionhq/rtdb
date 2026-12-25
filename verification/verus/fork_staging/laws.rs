// The uploads of a fork under way, between its writer and the collection.
use crate::{register::Ruling, staging_step::{
    Custody, Evidence, Next, Slot, Stage, aborting, admitting, admits_initial_fence, arming, expiring, finishing,
    has_open_writers, has_physical_obligations, is_logically_closed, is_writing, owes, paying, settling, visiting,
}};
use vstd::prelude::*;

verus! {

/// STAGING-1: until its deadline is certainly past, the collection neither closes an attempt nor ends an upload of it.
fn an_open_attempt_keeps_its_uploads(deadline: i64, witnessed: i64, ids: &[u128], after: Option<u128>)
    requires witnessed <= deadline,
{
    let expired = expiring(Stage::Writing, Some(deadline), witnessed);
    let visited = visiting(Stage::Writing, ids, after);
    assert(expired is Refuse && visited is Refuse);
}

/// STAGING-2: an upload is recorded, and may send, only while the attempt is open.
fn a_closed_attempt_lets_nothing_new_send(slot: Slot, same_slot: Slot, live: usize, closed: Stage, same_stage: Stage)
    requires !(closed is Writing), !(same_stage is Writing),
{
    let admitted = admitting(closed, slot, live);
    let authorized = arming(same_stage, same_slot, Custody::Attached);
    assert(admitted is Refuse && authorized is Refuse);
}

/// STAGING-3: an attempt is finished only when no upload is left that somebody has to end.
fn an_attempt_ends_without_debt(live: usize, ids: &[u128], after: Option<u128>, slot: Slot)
{
    let finished = finishing(Stage::Writing, live);
    assert(finished is Write ==> live == 0);
    let aborted = aborting(Stage::Writing, live);
    assert(aborted matches Ruling::Write(Next::Finished) ==> live == 0);
    let visited = visiting(Stage::Draining, ids, after);
    assert(visited matches Ruling::Write(None) ==> ids@.len() == 0);
    let settled = settling(Stage::Owing, slot, live);
    assert(settled matches Ruling::Write(Next::Finished) ==> slot is Named && live <= 1);
}

/// STAGING-4: the uploads of a closed attempt get their turns one after another, in a circle, so an upload that cannot be
/// ended now holds up no other.
fn every_debt_gets_its_turn(ids: &[u128], i: usize)
    requires
        i < ids@.len(),
        forall|a: int, b: int| 0 <= a < b < ids@.len() ==> #[trigger] ids@[a] < #[trigger] ids@[b],
{
    let visited = visiting(Stage::Owing, ids, Some(ids[i]));
    proof { if i + 1 < ids@.len() { assert(ids@[i as int] < ids@[i + 1]); } }
    assert(visited matches Ruling::Write(Some(turn)) && turn as int == if i + 1 < ids@.len() { i + 1 } else { 0 });
}

/// STAGING-5: an attempt whose writer is gone is closed by the collection once its deadline is past, and a closed one with
/// a recorded allocation is always visited.
fn a_left_attempt_has_somebody_who_ends_it(deadline: i64, witnessed: i64, ids: &[u128], after: Option<u128>)
    requires deadline < witnessed, ids@.len() > 0,
{
    let expired = expiring(Stage::Writing, Some(deadline), witnessed);
    assert(expired is Write);
    let allocated = owes(Custody::Allocated);
    let attached = owes(Custody::Attached);
    assert(allocated && attached);
    let first = visiting(Stage::Draining, ids, after);
    assert(first matches Ruling::Write(Some(_)));
    let next = visiting(Stage::Owing, ids, after);
    assert(next matches Ruling::Write(Some(_)));
}

/// STAGING-6: an upload that may have sent is paid only by proof that nothing more arrives, and never by a released
/// allocation.
fn a_released_allocation_pays_no_attachment(released: bool, settled: bool) {
    let by_release = paying(Custody::Attached, Evidence::Allocation { released });
    assert(by_release is Refuse);
    let by_proof = paying(Custody::Attached, Evidence::Transfer { settled });
    assert(by_proof is Write <==> settled);
}

/// STAGING-7: logical closure and open writers are disjoint, every open writer holds a physical obligation, and only an
/// unarmed upload is admitted initially.
fn stage_predicates_partition_writers_and_closure(stage: Stage, custody: Custody) {
    let closed = is_logically_closed(stage);
    let open = has_open_writers(stage);
    let phys = has_physical_obligations(stage);
    let writing = is_writing(stage);
    assert(!(closed && open));
    assert(open ==> phys);
    assert(writing ==> open && !closed && phys);
    let admits = admits_initial_fence(custody);
    let owed = owes(custody);
    assert(admits <==> !owed);
}

}
