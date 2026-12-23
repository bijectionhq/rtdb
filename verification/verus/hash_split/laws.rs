use vstd::prelude::*;

verus! {

/// The most steps that a part with `left` unread bits can still take, when each split makes at most 16 parts.
pub open spec fn steps(left: nat) -> nat
    decreases left,
{
    if left == 0 { 1 } else { 1 + 16 * steps((left - 1) as nat) }
}

/// The most steps that the waiting parts can still take.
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
    if less < more { steps_rise(less, (more - 1) as nat); }
}

proof fn work_joins(waiting: Seq<nat>, more: Seq<nat>)
    ensures work(waiting + more) == work(waiting) + work(more),
    decreases more.len(),
{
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

}
