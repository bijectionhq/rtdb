// What the bounds of a record keep out.
use crate::{bounds_step::*, register::Ruling};
use vstd::prelude::*;

verus! {

fn routing_gates_edits_and_replay_is_exact(edit: Option<Charges>, born: Charges, retry: Option<Charges>) {
    let unrouted = admit_edit(false, edit, born);
    let routed = admit_edit(true, edit, born);
    let permitted = permitted_edit(edit, born);
    assert(unrouted is Unrouted);
    assert(routed is Allowed <==> permitted);
    assert(routed is ExceedsBirth <==> !permitted);
    let plan = limit_read(Some(Some(born)));
    assert(plan is ReadOverride);
    if let LimitRead::ReadOverride(provision) = plan {
        let read = effective_limits(provision, Some(edit));
        let repeated = repeats_edit(read, retry);
        assert(repeated <==> edit == retry);
    }
}

/// A fresh read after an accepted edit returns exactly the edit, including a disablement.
fn accepted_limits_survive_readback(edit: Option<Charges>, born: Charges) {
    let accepted = permitted_edit(edit, born);
    let read = effective_limits(born, Some(edit));
    assert(read == edit);
    match read {
        None => assert(accepted),
        Some(asked) => {
            let bounded = within_birth(asked, born);
            assert(accepted == bounded);
        },
    }
}

/// RECORD-BOUNDS-1: the positions of a journal page have no gap and no repeat.
fn positions_have_no_gap(first: u64, index: u64, position: u64, after: u64)
    requires index < u64::MAX,
{
    let one = follows_in_page(first, index, position);
    let two = follows_in_page(first, index + 1, after);
    assert(one && two ==> after == position + 1);
}

/// RECORD-BOUNDS-2: a journal keeps its tip, and what it keeps begins no earlier when the tip advances.
fn a_journal_keeps_its_tip(tip: u64, later: u64, beyond: u64)
    requires 0 < tip <= later,
{
    let first = kept_from(tip, beyond);
    let next = kept_from(later, beyond);
    assert(first <= tip && first <= next);
}

/// RECORD-BOUNDS-3: a revocation that this process has seen is never forgotten.
fn a_seen_revocation_stays(same_size: bool) {
    let ruling = seeing(false, same_size);
    assert(ruling is Refuse);
}

/// RECORD-BOUNDS-4: limits that were raised to those of the birth can be set, and none above them.
fn the_birth_is_the_ceiling(asked: Charges, born: Charges)
    requires asked.stock_count > born.stock_count,
{
    let itself = within_birth(born, born);
    let above = within_birth(asked, born);
    assert(itself && !above);
}

}
