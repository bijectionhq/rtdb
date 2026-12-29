//! The arithmetic of a group's count: a step function over valid time, held as its steps in time order.
//!
//! What a count is at an instant is the total of the steps at or before it. A merge adds steps and moves the ones below a floor
//! to the start of time, which changes no total at the floor or after it. A count that a merge returns is never below zero at
//! any instant, so no reader has to guess what a negative one means. The Verus area `group_steps` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::algebra::cut;
use rtdb_value::timestamp::Timestamp;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) type Step = (Timestamp, i64);

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn share(step: Step, at: int) -> int { if step.0.0 <= at { step.1 as int } else { 0 } }

/// The total of the steps at or before `at`.
#[verifier::opaque]
pub open spec fn total(steps: Seq<Step>, at: int) -> int
    decreases steps.len(),
{
    if steps.len() == 0 { 0 } else { total(steps.drop_last(), at) + share(steps.last(), at) }
}

/// What the steps add up to, whatever their instants.
#[verifier::opaque]
pub open spec fn sum(steps: Seq<Step>) -> int
    decreases steps.len(),
{
    if steps.len() == 0 { 0 } else { sum(steps.drop_last()) + steps.last().1 as int }
}

pub open spec fn ascending(steps: Seq<Step>) -> bool {
    forall|i: int, j: int| 0 <= i < j < steps.len() ==> (#[trigger] steps[i]).0.0 < (#[trigger] steps[j]).0.0
}

pub proof fn total_splits(a: Seq<Step>, b: Seq<Step>, at: int)
    ensures total(a + b, at) == total(a, at) + total(b, at),
    decreases b.len(),
{
    reveal(total);
    if b.len() == 0 {
        assert(a + b =~= a);
    } else {
        assert((a + b).drop_last() =~= a + b.drop_last());
        assert((a + b).last() == b.last());
        total_splits(a, b.drop_last(), at);
    }
}

pub proof fn total_pushes(steps: Seq<Step>, step: Step, at: int)
    ensures total(steps.push(step), at) == total(steps, at) + share(step, at),
{
    reveal(total);
    assert(steps.push(step).drop_last() =~= steps);
}

pub proof fn total_inserts(steps: Seq<Step>, i: int, step: Step, at: int)
    requires 0 <= i <= steps.len(),
    ensures total(steps.insert(i, step), at) == total(steps, at) + share(step, at),
{
    let front = steps.take(i);
    let back = steps.skip(i);
    assert(steps =~= front + back);
    assert(steps.insert(i, step) =~= front.push(step) + back);
    total_splits(front, back, at);
    total_splits(front.push(step), back, at);
    total_pushes(front, step, at);
}

pub proof fn total_updates(steps: Seq<Step>, i: int, step: Step, at: int)
    requires 0 <= i < steps.len(),
    ensures total(steps.update(i, step), at) == total(steps, at) - share(steps[i], at) + share(step, at),
{
    let front = steps.take(i);
    let back = steps.skip(i + 1);
    assert(steps =~= front.push(steps[i]) + back);
    assert(steps.update(i, step) =~= front.push(step) + back);
    total_splits(front.push(steps[i]), back, at);
    total_splits(front.push(step), back, at);
    total_pushes(front, steps[i], at);
    total_pushes(front, step, at);
}

/// Past the last step every instant has the same total.
pub proof fn total_settles(steps: Seq<Step>, a: int, b: int)
    requires forall|i: int| 0 <= i < steps.len() ==> (#[trigger] steps[i]).0.0 <= a && steps[i].0.0 <= b,
    ensures total(steps, a) == total(steps, b),
    decreases steps.len(),
{
    reveal(total);
    if steps.len() > 0 {
        assert(steps.last() == steps[steps.len() - 1]);
        assert forall|i: int| 0 <= i < steps.drop_last().len() implies
            (#[trigger] steps.drop_last()[i]).0.0 <= a && steps.drop_last()[i].0.0 <= b by {
            assert(steps.drop_last()[i] == steps[i]);
        }
        total_settles(steps.drop_last(), a, b);
    }
}

}

/// Whether a stored row holds a count as [`merge`] writes it: its steps ascend, and each of them changes the count.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (ascending(steps@) && forall|i: int| 0 <= i < steps@.len() ==> (#[trigger] steps@[i]).1 != 0),
))]
pub(super) fn stands(steps: &[Step]) -> bool {
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= steps@.len(),
            forall|a: int, b: int| 0 <= a < b < i ==> (#[trigger] steps@[a]).0.0 < (#[trigger] steps@[b]).0.0,
            forall|a: int| 0 <= a < i ==> (#[trigger] steps@[a]).1 != 0,
        decreases steps@.len() - i,
    ))]
    while i < steps.len() {
        if steps[i].1 == 0 { return false; }
        if i > 0 && steps[i].0.0 <= steps[i - 1].0.0 { return false; }
        i += 1;
    }
    true
}

/// Whether the steps add up to more than nothing at some instant, in the order in which they are given.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == exists|n: int| 0 <= n <= steps@.len() && #[trigger] sum(steps@.take(n)) > 0,
))]
pub(super) fn raises(steps: &[Step]) -> bool {
    let mut held = 0i128;
    let mut i = 0;
    #[cfg(verus_keep_ghost)]
    proof! { assert(sum(steps@.take(0)) == 0) by { reveal(sum); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= steps@.len(),
            held == sum(steps@.take(i as int)),
            -(i as int * 0x8000_0000_0000_0000) <= held <= i as int * 0x8000_0000_0000_0000,
            forall|n: int| 0 <= n <= i ==> #[trigger] sum(steps@.take(n)) <= 0,
        decreases steps@.len() - i,
    ))]
    while i < steps.len() {
        #[cfg(verus_keep_ghost)]
        proof! {
            let next = steps@.take(i as int + 1);
            assert(next.drop_last() =~= steps@.take(i as int));
            assert(next.last() == steps@[i as int]);
            assert(sum(next) == held + steps@[i as int].1) by { reveal(sum); }
        }
        held += steps[i].1 as i128;
        i += 1;
        if held > 0 { return true; }
    }
    false
}

/// How many rows count at `at`. A total that no count can be is held to the range.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    0 <= total(steps@, at.0 as int) <= u64::MAX ==> out == total(steps@, at.0 as int),
))]
pub(super) fn count_at(steps: &[Step], at: Timestamp) -> u64 {
    let mut sum = 0i128;
    let mut i = 0;
    #[cfg(verus_keep_ghost)]
    proof! { assert(total(steps@.take(0), at.0 as int) == 0) by { reveal(total); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= steps@.len(),
            sum == total(steps@.take(i as int), at.0 as int),
            -(i as int * 0x8000_0000_0000_0000) <= sum <= i as int * 0x8000_0000_0000_0000,
        decreases steps@.len() - i,
    ))]
    while i < steps.len() {
        let (time, step) = steps[i];
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(steps@.take(i as int + 1) =~= steps@.take(i as int).push(steps@[i as int]));
            total_pushes(steps@.take(i as int), steps@[i as int], at.0 as int);
        }
        if time.0 <= at.0 { sum += step as i128; }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(steps@.take(i as int) =~= steps@); }
    if sum < 0 { 0 } else if sum > u64::MAX as i128 { u64::MAX } else { sum as u64 }
}

/// Adds one step in its place. `false` when the step at its instant would leave the range, and then `held` is of no use.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ascending(old(held)@),
    ensures out ==> {
        &&& ascending(final(held)@)
        &&& forall|at: int| #[trigger] total(final(held)@, at) == total(old(held)@, at) + share((time, step), at)
    },
))]
fn add(held: &mut Vec<Step>, time: Timestamp, step: i64) -> bool {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost before = held@; }
    let test = {
        #[cfg_attr(verus_keep_ghost, verus_spec(earlier => ensures earlier == (other.0.0 < time.0)))]
        |other: &Step| -> bool { other.0.0 < time.0 }
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int, j: int| 0 <= i < j < held@.len() && (#[trigger] held@[j]).0.0 < time.0
            implies (#[trigger] held@[i]).0.0 < time.0 by {}
    }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(|other: Step| other.0.0 < time.0) }
    let at = cut::partition_point(held.as_slice(), test);
    if at < held.len() && held[at].0.0 == time.0 {
        let Some(sum) = held[at].1.checked_add(step) else { return false; };
        held[at] = (time, sum);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(held@ =~= before.update(at as int, (time, sum)));
            assert forall|t: int| #[trigger] total(held@, t) == total(before, t) + share((time, step), t) by {
                total_updates(before, at as int, (time, sum), t);
            }
        }
    } else {
        held.insert(at, (time, step));
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(held@ =~= before.insert(at as int, (time, step)));
            assert forall|t: int| #[trigger] total(held@, t) == total(before, t) + share((time, step), t) by {
                total_inserts(before, at as int, (time, step), t);
            }
        }
    }
    true
}

/// Adds `steps`, each one below `floor` at the start of time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ascending(old(held)@),
    ensures out ==> {
        &&& ascending(final(held)@)
        &&& forall|at: int| floor.0 <= at ==> #[trigger] total(final(held)@, at) == total(old(held)@, at) + total(steps@, at)
    },
))]
fn add_all(held: &mut Vec<Step>, steps: &[Step], floor: Timestamp) -> bool {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost before = held@; }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|at: int| #[trigger] total(steps@.take(0), at) == 0 by { reveal(total); }
    }
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= steps@.len(),
            ascending(held@),
            forall|at: int| floor.0 <= at ==> #[trigger] total(held@, at) == total(before, at) + total(steps@.take(i as int), at),
        decreases steps@.len() - i,
    ))]
    while i < steps.len() {
        let (time, step) = steps[i];
        let time = if time.0 < floor.0 { Timestamp(i64::MIN) } else { time };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost earlier = held@; }
        if !add(held, time, step) { return false; }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|at: int| floor.0 <= at implies
                #[trigger] total(held@, at) == total(before, at) + total(steps@.take(i as int + 1), at) by {
                assert(steps@.take(i as int + 1) =~= steps@.take(i as int).push(steps@[i as int]));
                total_pushes(steps@.take(i as int), steps@[i as int], at);
                assert(total(earlier, at) == total(before, at) + total(steps@.take(i as int), at));
            }
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(steps@.take(i as int) =~= steps@); }
    true
}

/// The steps of both counts, those below `floor` joined at the start of time, and none of them zero. `None` when a sum leaves
/// the range or the count would be below zero at some instant.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(merged) ==> {
        &&& ascending(merged@)
        &&& forall|i: int| 0 <= i < merged@.len() ==> (#[trigger] merged@[i]).1 != 0
        &&& forall|at: int| floor.0 <= at ==> #[trigger] total(merged@, at) == total(left@, at) + total(right@, at)
        &&& forall|at: int| 0 <= #[trigger] total(merged@, at) <= i64::MAX
    },
))]
pub(super) fn merge(left: &[Step], right: &[Step], floor: Timestamp) -> Option<Vec<Step>> {
    let mut held: Vec<Step> = Vec::new();
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|at: int| #[trigger] total(held@, at) == 0 by { reveal(total); }
    }
    if !add_all(&mut held, left, floor) || !add_all(&mut held, right, floor) { return None; }
    let mut merged: Vec<Step> = Vec::new();
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(merged@ =~= held@.take(0));
        assert forall|at: int| #[trigger] total(merged@, at) == 0 by { reveal(total); }
    }
    let mut running = 0i64;
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= held@.len(),
            ascending(held@),
            ascending(merged@),
            0 <= running,
            forall|k: int, j: int| 0 <= k < merged@.len() && i <= j < held@.len() ==>
                (#[trigger] merged@[k]).0.0 < (#[trigger] held@[j]).0.0,
            forall|k: int| 0 <= k < merged@.len() ==> (#[trigger] merged@[k]).1 != 0,
            forall|at: int| #[trigger] total(merged@, at) == total(held@.take(i as int), at),
            forall|at: int| 0 <= #[trigger] total(merged@, at) <= i64::MAX,
            running == total(merged@, i64::MAX as int),
        decreases held@.len() - i,
    ))]
    while i < held.len() {
        let (time, step) = held[i];
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = merged@; }
        running = match running.checked_add(step) { Some(sum) => sum, None => return None };
        if running < 0 { return None; }
        if step != 0 { merged.push((time, step)); }
        #[cfg(verus_keep_ghost)]
        proof! {
            total_pushes(before, (time, step), i64::MAX as int);
            assert forall|at: int| #[trigger] total(merged@, at) == total(held@.take(i as int + 1), at)
                && 0 <= total(merged@, at) <= i64::MAX by {
                assert(held@.take(i as int + 1) =~= held@.take(i as int).push(held@[i as int]));
                total_pushes(held@.take(i as int), held@[i as int], at);
                total_pushes(before, (time, step), at);
                assert(total(before, at) == total(held@.take(i as int), at));
                if time.0 <= at { total_settles(before, at, i64::MAX as int); }
            }
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(held@.take(i as int) =~= held@); }
    Some(merged)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn steps(steps: &[(i64, i64)]) -> Vec<Step> { steps.iter().map(|&(at, step)| (Timestamp(at), step)).collect() }

    #[test]
    fn a_merge_keeps_every_total_from_the_floor_on() {
        let (left, right) = (steps(&[(i64::MIN, 3), (20, 2), (40, -1)]), steps(&[(35, 4), (5, -2), (20, -2), (40, 1)]));
        for floor in [i64::MIN, 5, 20, 21, 40, 50] {
            let merged = merge(&left, &right, Timestamp(floor)).unwrap();
            assert!(merged.is_sorted_by(|a, b| a.0 < b.0) && merged.iter().all(|step| step.1 != 0));
            for at in [5, 19, 20, 34, 35, 40, 60, i64::MAX].into_iter().filter(|at| *at >= floor) {
                let at = Timestamp(at);
                assert_eq!(count_at(&merged, at), count_at(&left, at) + 4 * u64::from(at.0 >= 35) + u64::from(at.0 >= 40)
                    - 2 - 2 * u64::from(at.0 >= 20), "{floor} {at:?}");
            }
        }
    }

    #[test]
    fn a_stored_count_ascends_and_holds_no_empty_step() {
        assert!(stands(&[]) && stands(&steps(&[(1, 2), (2, -1)])));
        assert!(!stands(&steps(&[(1, 2), (1, 3)])) && !stands(&steps(&[(2, 1), (1, 1)])) && !stands(&steps(&[(1, 0)])));
    }

    #[test]
    fn a_count_that_leaves_its_range_is_refused_and_never_wraps() {
        assert_eq!(merge(&steps(&[(1, i64::MAX)]), &steps(&[(2, 1)]), Timestamp(0)), None);
        assert_eq!(merge(&steps(&[(1, i64::MAX)]), &steps(&[(1, 1)]), Timestamp(0)), None);
        assert_eq!(merge(&steps(&[(1, 1)]), &steps(&[(2, -2), (3, 5)]), Timestamp(0)), None);
        assert_eq!(count_at(&steps(&[(1, i64::MAX), (2, i64::MAX), (3, i64::MAX)]), Timestamp(9)), u64::MAX);
        assert_eq!(count_at(&steps(&[(1, -1)]), Timestamp(9)), 0);
    }
}
