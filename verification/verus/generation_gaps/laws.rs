use crate::certified::{Certified, certifies, in_order, sealed};
use crate::leftover::any_past;
use crate::gaps::{gaps, holds, within};
use vstd::prelude::*;

verus! {

/// A position that no range certifies is in a gap, so the incident of the drop names it.
fn an_uncertified_position_is_named(certified: &[(u64, u64)], end: u64, Ghost(at): Ghost<int>)
    requires
        1 <= at <= end,
        !holds(certified@, at),
{
    let named = gaps(certified, end);
    assert(holds(named@, at));
}

/// Without a gap every position up to the end is certified.
fn no_gap_means_that_everything_is_certified(certified: &[(u64, u64)], end: u64, Ghost(at): Ghost<int>)
    requires 1 <= at <= end,
{
    let named = gaps(certified, end);
    if named.len() == 0 {
        assert(holds(certified@, at) || holds(named@, at));
        assert(!holds(named@, at));
        assert(holds(certified@, at));
    }
}

/// In an ordered manifest one pack or the retired prefix holds a generation, and never two of them.
proof fn a_generation_is_covered_once(retired: u64, packs: Seq<(u64, u64)>, i: int, j: int, at: int)
    requires
        in_order(retired, packs),
        0 <= i < packs.len(),
        0 <= j < packs.len(),
        within(packs[i], at),
    ensures
        retired < at,
        within(packs[j], at) ==> i == j,
{
    if i < j { assert(packs[i].1 < packs[j].0); }
    if j < i { assert(packs[j].1 < packs[i].0); }
}

/// Two packs that hold the same generation leave every answer Unknown.
fn overlapping_packs_are_never_known(
    evidence: &Certified, first: u64, live_through: u64, end: u64, Ghost(i): Ghost<int>, Ghost(j): Ghost<int>, Ghost(at): Ghost<int>,
)
    requires
        0 <= i < j < evidence.packs@.len(),
        within(evidence.packs@[i], at),
        within(evidence.packs@[j], at),
{
    let answers = (evidence.stored(), evidence.through_end(end), evidence.through_loss(live_through, end).known, evidence.through_held_end(first, end));
    proof {
        if in_order(evidence.retired, evidence.packs@) { a_generation_is_covered_once(evidence.retired, evidence.packs@, i, j, at); }
    }
    assert(!answers.0 && !answers.1 && !answers.2 && !answers.3);
}

/// A checked end is never Known while the packs below the first one are missing.
fn a_gap_at_the_beginning_is_unknown(evidence: &Certified, end: u64)
    requires
        evidence.root is None,
        evidence.packs@.len() > 0,
        evidence.packs@[0].0 > evidence.retired + 1,
{
    let known = evidence.through_end(end);
    proof {
        let packs = evidence.packs@;
        let at = evidence.retired + 1;
        if in_order(evidence.retired, packs) {
            if holds(packs, at) {
                let i = choose|i: int| 0 <= i < packs.len() && within(#[trigger] packs[i], at);
                if i > 0 { assert(packs[0].1 < packs[i].0); }
            }
            assert(!certifies(evidence.root, evidence.retired, packs, at));
            if packs.len() > 1 { assert(packs[0].1 < packs[packs.len() - 1].0); }
            assert(at <= sealed(evidence.retired, packs));
        }
    }
    assert(!known);
}

/// The opened segment and the evidence hold every generation of a log whose last segment was opened.
fn a_held_end_owes_nothing(evidence: &Certified, first: u64, end: u64, Ghost(at): Ghost<int>)
    requires 1 <= at <= end,
{
    let known = evidence.through_held_end(first, end);
    if known { assert(first <= at || certifies(evidence.root, evidence.retired, evidence.packs@, at)); }
}

/// A checked loss that is certified through its durable point owes no generation above it.
fn a_loss_owes_nothing_above_its_durable_point(evidence: &Certified, durable: u64, end: u64)
    requires
        evidence.root == Some(durable),
        evidence.packs@.len() == 0,
        evidence.retired <= durable <= end,
{
    let loss = evidence.through_loss(durable, end);
    assert(loss.known && loss.leftover is None);
}

/// A root past the end of a declared loss blocks no answer and is named.
fn a_root_past_the_end_of_a_loss_is_named(evidence: &Certified, live_through: u64, end: u64, at: u64)
    requires
        evidence.root == Some(at),
        evidence.packs@.len() == 0,
        live_through <= end < at,
{
    let loss = evidence.through_loss(live_through, end);
    assert(loss.known && loss.leftover == Some(at));
}

/// Without a loss a root past the end contradicts the end, also where a last segment was opened.
fn a_root_past_the_end_is_unknown_without_a_loss(evidence: &Certified, first: u64, end: u64, at: u64)
    requires
        evidence.root == Some(at),
        end < at,
        sealed(evidence.retired, evidence.packs@) < at,
{
    let checked = evidence.through_end(end);
    let held = evidence.through_held_end(first, end);
    assert(certifies(evidence.root, evidence.retired, evidence.packs@, at as int));
    assert(!checked && !held);
}

/// The root that the answer to a loss names holds the collection wherever the successor starts at or before the end.
fn a_named_leftover_holds_the_collection(evidence: &Certified, live_through: u64, end: u64, start: u64, roots: &[u64], Ghost(i): Ghost<int>)
    requires
        start <= end,
        0 <= i < roots@.len(),
        evidence.root == Some(roots@[i]),
{
    let loss = evidence.through_loss(live_through, end);
    let left = any_past(start, roots);
    assert(loss.leftover is Some ==> left);
}

}
