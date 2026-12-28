use crate::hash_split::Split;
use vstd::prelude::*;

verus! {

/// The most steps that a part with `left` unread bits can still take, when each split makes at most 16 parts.
#[verifier::opaque]
pub open spec fn steps(left: nat) -> nat
    decreases left,
{
    if left == 0 { 1 } else { 1 + 16 * steps((left - 1) as nat) }
}

/// The most steps that the waiting parts can still take.
#[verifier::opaque]
pub open spec fn work(parts: Seq<nat>) -> nat
    decreases parts.len(),
{
    if parts.len() == 0 { 0 } else { work(parts.drop_last()) + steps(parts.last()) }
}

proof fn steps_rise(less: nat, more: nat)
    requires less <= more,
    ensures steps(less) <= steps(more),
    decreases more,
{
    reveal_with_fuel(steps, 1);
    if less < more { steps_rise(less, (more - 1) as nat); }
}

proof fn work_joins(waiting: Seq<nat>, more: Seq<nat>)
    ensures work(waiting + more) == work(waiting) + work(more),
    decreases more.len(),
{
    reveal_with_fuel(work, 1);
    if more.len() == 0 {
        assert(waiting + more =~= waiting);
    } else {
        let all = waiting + more;
        assert(all.drop_last() =~= waiting + more.drop_last());
        assert(all.last() == more.last());
        work_joins(waiting, more.drop_last());
    }
}

proof fn work_is_bounded(parts: Seq<nat>, most: nat)
    requires forall|i: int| 0 <= i < parts.len() ==> #[trigger] parts[i] <= most,
    ensures work(parts) <= parts.len() * steps(most),
    decreases parts.len(),
{
    reveal_with_fuel(work, 1);
    if parts.len() > 0 {
        let rest = parts.drop_last();
        assert forall|i: int| 0 <= i < rest.len() implies #[trigger] rest[i] <= most by { assert(rest[i] == parts[i]); }
        work_is_bounded(rest, most);
        steps_rise(parts.last(), most);
        let (count, each) = (rest.len(), steps(most));
        assert((count + 1) * each == count * each + each) by (nonlinear_arith);
    }
}

/// The waiting parts come to an end: a part is read, or its at most 16 parts take its place and each has fewer unread
/// bits (`Split::again`). Either way less work is left.
pub proof fn a_step_shrinks_the_work(waiting: Seq<nat>, part: nat, parts: Seq<nat>)
    requires parts.len() <= 16, forall|i: int| 0 <= i < parts.len() ==> #[trigger] parts[i] < part,
    ensures work(waiting + parts) < work(waiting.push(part)),
{
    reveal_with_fuel(work, 1);
    reveal_with_fuel(steps, 1);
    assert(waiting.push(part).drop_last() =~= waiting);
    work_joins(waiting, parts);
    if parts.len() > 0 {
        assert(parts[0] < part);
        let most = (part - 1) as nat;
        work_is_bounded(parts, most);
        let (count, each) = (parts.len(), steps(most));
        assert(count * each <= 16 * each) by (nonlinear_arith) requires count <= 16, each >= 0;
    }
}

/// The parts hold each row of a page once: in the part of its hash, and in no other.
pub proof fn a_row_is_in_the_part_of_its_hash(split: Split, page: usize, hashes: Seq<u32>, part: nat, count: int, row: usize)
    requires 0 <= count <= hashes.len(), hashes.len() <= usize::MAX,
    ensures
        split.dealt(page, hashes, part, count).contains((page, row))
            == (row < count && split.part_of(hashes[row as int]) == part),
        split.dealt(page, hashes, part, count).no_duplicates(),
    decreases count,
{
    reveal_with_fuel(Split::dealt, 1);
    if count > 0 {
        a_row_is_in_the_part_of_its_hash(split, page, hashes, part, count - 1, row);
        let last = (page, (count - 1) as usize);
        a_row_is_in_the_part_of_its_hash(split, page, hashes, part, count - 1, last.1);
        if split.part_of(hashes[count - 1]) == part {
            let before = split.dealt(page, hashes, part, count - 1);
            let all = before.push(last);
            assert(all[before.len() as int] == last);
            if before.contains((page, row)) {
                let at = choose|at: int| 0 <= at < before.len() && before[at] == (page, row);
                assert(all[at] == (page, row));
            }
            if all.contains((page, row)) {
                let at = choose|at: int| 0 <= at < all.len() && all[at] == (page, row);
                if at < before.len() { assert(before[at] == (page, row)); }
            }
            assert forall|a: int, b: int| 0 <= a < all.len() && 0 <= b < all.len() && a != b implies all[a] != all[b] by {
                if a < before.len() && all[a] == last { assert(before[a] == last); }
                if b < before.len() && all[b] == last { assert(before[b] == last); }
            }
        }
    }
}

}
