// What the owner of a register with a bounded history rests on (`history/table_versions.rs`): it applies each new change
// to the head, and each change that leaves the line to the base.
use crate::coord::Version;
use crate::stepped_line::{stepped, upto, Changes, SteppedLine};
use vstd::prelude::*;

verus! {

pub open spec fn next_base<S, C>(base: S, left: Option<C>, step: spec_fn(S, C) -> S) -> S {
    match left { Some(change) => step(base, change), None => base }
}

/// The first change may be applied to the base instead.
proof fn first_in_base<S, C>(base: S, changes: Changes<C>, step: spec_fn(S, C) -> S)
    requires changes.len() > 0,
    ensures stepped(step(base, changes[0].1), changes.skip(1), step) == stepped(base, changes, step),
    decreases changes.len(),
{
    reveal(stepped);
    let rest = changes.drop_last();
    if changes.len() == 1 {
        assert(changes.last() == changes[0]);
        assert(rest.len() == 0);
        assert(changes.skip(1).len() == 0);
        assert(stepped(base, rest, step) == base);
    } else {
        first_in_base(base, rest, step);
        assert(rest[0] == changes[0]);
        assert(changes.skip(1).last() == changes.last());
        assert(changes.skip(1).drop_last() =~= rest.skip(1));
    }
}

/// A cut that reaches the first change reaches the same later ones without it.
proof fn first_is_reached<C>(changes: Changes<C>, through: u64)
    requires changes.len() > 0, changes[0].0.0 <= through,
    ensures
        upto(changes, through).len() > 0,
        upto(changes, through)[0] == changes[0],
        upto(changes.skip(1), through) == upto(changes, through).skip(1),
    decreases changes.len(),
{
    reveal(upto);
    if changes.last().0.0 <= through {
        if changes.len() > 1 { assert(changes.skip(1).last() == changes.last()); }
    } else {
        assert(changes.len() > 1) by { if changes.len() == 1 { assert(changes.last() == changes[0]); } }
        let rest = changes.drop_last();
        assert(rest[0] == changes[0]);
        first_is_reached(rest, through);
        assert(changes.skip(1).last() == changes.last());
        assert(changes.skip(1).drop_last() =~= rest.skip(1));
    }
}

/// STEPPED-1: a new change alters no answer below it. Every cut that the line still answers reads the register as if no
/// change had ever left, and the new head is the old one with the change applied.
pub fn a_change_that_leaves_still_counts<S, C, const N: usize>(
    line: &mut SteppedLine<C, N>, at: Version, change: C, Ghost(base): Ghost<S>, Ghost(step): Ghost<spec_fn(S, C) -> S>,
) -> (left: Option<C>)
    requires old(line).wf(), !old(line).joins(at.0),
    ensures
        final(line).wf(),
        forall|through: u64| final(line).since() <= through ==>
            stepped(next_base(base, left, step), #[trigger] upto(final(line).view(), through), step)
                == stepped(base, upto(old(line).view().push((at, change)), through), step),
        stepped(next_base(base, left, step), final(line).view(), step)
            == step(stepped(base, old(line).view(), step), change),
{
    let ghost held = line.view();
    let ghost whole = held.push((at, change));
    let left = line.enter(at, change);
    proof {
        assert(whole.drop_last() =~= held);
        assert(whole.last() == (at, change));
        assert(stepped(base, whole, step) == step(stepped(base, held, step), change)) by { reveal(stepped); }
        if left is Some {
            assert(held.skip(1).push((at, change)) =~= whole.skip(1));
            assert(whole[0] == held[0]);
            first_in_base(base, whole, step);
            assert forall|through: u64| line.since() <= through implies
                stepped(next_base(base, left, step), #[trigger] upto(line.view(), through), step)
                    == stepped(base, upto(whole, through), step) by {
                first_is_reached(whole, through);
                first_in_base(base, upto(whole, through), step);
            }
        }
    }
    left
}

/// STEPPED-2: a change that joins the newest one alters no earlier answer, and the head moves by what is new in it.
pub proof fn a_joined_change_adds_what_is_new<S, C>(
    base: S, changes: Changes<C>, whole: C, fresh: C, step: spec_fn(S, C) -> S, through: u64,
)
    requires
        changes.len() > 0,
        forall|state: S| #[trigger] step(state, whole) == step(step(state, changes.last().1), fresh),
    ensures
        ({
            let next = changes.drop_last().push((changes.last().0, whole));
            &&& stepped(base, next, step) == step(stepped(base, changes, step), fresh)
            &&& through < changes.last().0.0 ==> upto(next, through) == upto(changes, through)
        }),
{
    reveal(stepped);
    reveal(upto);
    let next = changes.drop_last().push((changes.last().0, whole));
    assert(next.drop_last() =~= changes.drop_last());
    assert(next.last() == (changes.last().0, whole));
}

}
