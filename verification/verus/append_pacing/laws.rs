//! What a seat holds in flight is exactly the claims that did not end, in whatever order they end.

use crate::append_capacity_step::clamp_ticks;
use crate::pacing::{Claim, Occupied, Pace, backoff, next_generation};
use crate::samples::{live, Bucket};
use vstd::prelude::*;

verus! {

pub(crate) open spec fn total(charges: Seq<u64>) -> int
    decreases charges.len(),
{
    if charges.len() == 0 { 0 } else { total(charges.drop_last()) + charges.last() }
}

/// `held` is what the open claims with these charges took.
pub(crate) open spec fn holds(held: Occupied, charges: Seq<u64>) -> bool {
    held.groups == charges.len() && held.bytes == total(charges)
}

proof fn without_one(charges: Seq<u64>, i: int)
    requires 0 <= i < charges.len(),
    ensures total(charges.remove(i)) == total(charges) - charges[i],
    decreases charges.len(),
{
    let rest = charges.remove(i);
    if i == charges.len() - 1 {
        assert(rest =~= charges.drop_last());
    } else {
        without_one(charges.drop_last(), i);
        assert(rest.drop_last() =~= charges.drop_last().remove(i));
        assert(rest.last() == charges.last());
    }
}

proof fn none_is_negative(charges: Seq<u64>)
    ensures total(charges) >= 0,
    decreases charges.len(),
{
    if charges.len() > 0 { none_is_negative(charges.drop_last()); }
}

/// Sampling counts every dispatched packet, even when a logical batch spans several physical packets.
fn a_dispatch_is_counted_once(held: &mut Occupied, pace: &Pace, bytes: u64, now: u64, Ghost(charges): Ghost<Seq<u64>>) -> (out: Claim)
    requires
        holds(*old(held), charges),
        charges.len() < usize::MAX,
    ensures
        holds(*final(held), charges.push(out.charge)),
{
    let out = held.sample(pace, bytes, now);
    assert(charges.push(out.charge).drop_last() =~= charges);
    out
}

/// The writer's dispatch check keeps the number of logical groups within its configured cap.
fn a_slot_is_handed_out_once(held: &mut Occupied, pace: &Pace, bytes: u64, now: u64, Ghost(charges): Ghost<Seq<u64>>) -> (out: Option<Claim>)
    requires
        holds(*old(held), charges),
        charges.len() <= pace.cap,
        pace.cap > 0,
    ensures
        match out {
            Some(claim) => holds(*final(held), charges.push(claim.charge)) && charges.len() + 1 <= pace.cap,
            None => holds(*final(held), charges) && charges.len() > 0,
        },
{
    if !pace.admits(held.groups, held.bytes) { return None; }
    Some(a_dispatch_is_counted_once(held, pace, bytes, now, Ghost(charges)))
}

/// The end of any open claim gives back its slot and its bytes, and touches no other claim.
fn an_ended_claim_gives_back_what_it_took(held: &mut Occupied, claim: &Claim, Ghost(charges): Ghost<Seq<u64>>, Ghost(i): Ghost<int>)
    requires
        holds(*old(held), charges),
        0 <= i < charges.len(),
        charges[i] == claim.charge,
    ensures
        holds(*final(held), charges.remove(i)),
{
    proof {
        without_one(charges, i);
        none_is_negative(charges.remove(i));
    }
    held.release(claim);
}

/// Of two claims under the same limits only the first unknown outcome moves the budget.
fn one_failed_round_shrinks_once(pace: &mut Pace, first: &Claim, second: &Claim)
    requires
        old(pace).within(),
        first.generation == old(pace).generation,
        second.generation == first.generation,
    ensures
        final(pace).budget == backoff(old(pace).budget),
        final(pace).generation == next_generation(first.generation),
        !final(pace).probing,
{
    pace.unknown(first);
    let ghost after = *pace;
    pace.unknown(second);
    assert(pace.budget == after.budget && pace.generation == after.generation);
}

/// Even after the local clock saturates, the age of a pending claim cannot decrease.
fn elapsed_never_retreats(claim: &Claim, early: u128, late: u128)
    requires early <= late,
{
    let first = claim.elapsed(clamp_ticks(early));
    let last = claim.elapsed(clamp_ticks(late));
    assert(first <= last);
}

/// A second takes over the bucket of an earlier one only after the samples there stopped counting.
proof fn a_bucket_is_taken_over_when_it_is_dead(held: Bucket, second: u64)
    requires
        held.second < second,
        held.second % 60 == second % 60,
    ensures
        !live(held, second),
{
}

}
