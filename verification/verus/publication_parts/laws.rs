use crate::{contribution::{Contribution, Indexed, Ordinals, Slot, shared_guards}, stage};
use std::num::TryFromIntError;
use vstd::prelude::*;

verus! {

/// M59. Reading the inverse map at any staged position recovers its
/// source ordinal, independently for each arm of the submission.
fn arm_ordinals_round_trip<M>(
    primary: &[Indexed<&M>], alternative: &[Indexed<&M>],
) -> (out: Result<Ordinals, TryFromIntError>)
    requires
        forall|i: int| 0 <= i < primary@.len() ==> (#[trigger] primary@[i]).0 <= u32::MAX,
        forall|i: int| 0 <= i < alternative@.len() ==> (#[trigger] alternative@[i]).0 <= u32::MAX,
    ensures
        out.is_ok(),
        out matches Ok(maps) ==> {
            &&& maps.primary@.len() == primary@.len()
            &&& maps.alternative@.len() == alternative@.len()
            &&& forall|i: int| 0 <= i < primary@.len() ==> #[trigger] maps.primary@[i] == primary@[i].0
            &&& forall|i: int| 0 <= i < alternative@.len() ==> #[trigger] maps.alternative@[i] == alternative@[i].0
        },
{
    let mut maps = stage::plan::<(), ()>(None).ordinals;
    let first: Contribution<'_, (), M, ()> = Contribution::Primary(primary);
    let second: Contribution<'_, (), M, ()> = Contribution::Fallback(alternative);
    first.ordinals(&mut maps)?;
    second.ordinals(&mut maps)?;
    Ok(maps)
}

/// A section of shared guards alone, and the request that carries one part of it.
type Piece<'a, G> = Contribution<'a, G, (), ()>;
type GuardRequest<'a, G> = (usize, Option<u64>, &'a [G]);

spec fn encoded_piece<'a, G>(
    pieces: Seq<Piece<'a, G>>, requests: Seq<GuardRequest<'a, G>>, claim: u64, limit: usize, i: int,
) -> bool {
    &&& requests[i].0 == i
    &&& requests[i].1 == if i == 0 { Some(claim) } else { None }
    &&& 0 < requests[i].2@.len() <= limit
    &&& pieces[i] matches Contribution::Guards { items, .. } && items@ == requests[i].2@
}

/// The requests are the pieces in order, and the pieces hold each guard once at its own ordinal.
spec fn exact_parts<'a, G>(
    guards: &[G], pieces: Seq<Piece<'a, G>>, requests: Seq<GuardRequest<'a, G>>, claim: u64, limit: usize,
) -> bool {
    &&& pieces.len() == requests.len()
    &&& forall|i: int| 0 <= i < pieces.len() ==> #[trigger] encoded_piece(pieces, requests, claim, limit, i)
    &&& stage::trace(pieces).len() == guards@.len()
    &&& forall|i: int| 0 <= i < guards@.len() ==>
        #[trigger] stage::trace(pieces)[i] == Slot::<'a, G, (), ()>::Shared(i, &guards@[i])
}

proof fn first_in_piece<T>(xs: Seq<Seq<T>>, i: int)
    requires 0 <= i < xs.len(), xs[i].len() > 0,
    ensures ({
        let start = xs.take(i).flatten().len() as int;
        &&& 0 <= start < xs.flatten().len()
        &&& xs.flatten()[start] == xs[i][0]
    }),
{
    let prior = xs.take(i);
    let one = seq![xs[i]];
    assert(xs =~= prior + xs.skip(i));
    assert(xs.skip(i) =~= one + xs.skip(i + 1));
    one.lemma_flatten_one_element();
    vstd::seq_lib::lemma_flatten_concat(one, xs.skip(i + 1));
    vstd::seq_lib::lemma_flatten_concat(prior, xs.skip(i));
    let start = prior.flatten().len() as int;
    assert(xs.skip(i).flatten()[0] == xs[i][0]);
    assert(xs.flatten()[start] == xs.skip(i).flatten()[0]);
}

proof fn nonempty_pieces<T>(xs: Seq<Seq<T>>)
    requires forall|i: int| 0 <= i < xs.len() ==> #[trigger] xs[i].len() > 0,
    ensures xs.len() <= xs.flatten().len(),
    decreases xs.len(),
{
    if xs.len() > 0 {
        assert(xs[0].len() > 0);
        let rest = xs.drop_first();
        assert forall|i: int| 0 <= i < rest.len() implies #[trigger] rest[i].len() > 0 by {
            assert(rest[i] == xs[i + 1]);
        }
        nonempty_pieces(rest);
        assert(xs.flatten() == xs[0] + rest.flatten());
    }
}

/// An encoder with room for `limit` guards in a part. Splitting succeeds for each positive limit, also for one guard in
/// a part. The requests carry every guard once and in order, the parts are numbered without a gap, and the first alone
/// carries the claim.
fn shared_requests<'a, G>(guards: &'a [G], claim: u64, limit: usize)
    -> (out: (stage::Plan<GuardRequest<'a, G>, u64>, Result<bool, TryFromIntError>))
    requires guards@.len() <= u32::MAX + 1, limit > 0,
    ensures
        out.1 == Ok::<bool, TryFromIntError>(true),
        out.0.parts@.len() <= guards@.len() <= out.0.parts@.len() * limit,
        out.0.ordinals.primary@.len() == 0,
        out.0.ordinals.alternative@.len() == 0,
        out.0.claim == if guards@.len() == 0 { Some(claim) } else { None },
        exists|pieces: Seq<Piece<'a, G>>| #[trigger] exact_parts(guards, pieces, out.0.parts@, claim, limit),
{
    let mut plan = stage::plan(Some(claim));
    let ghost before = plan;
    let shared: Piece<'a, G> = shared_guards(guards);
    let prepare = |piece: &Piece<'a, G>, n: usize, c: Option<u64>|
        -> (r: Result<(GuardRequest<'a, G>, bool), TryFromIntError>)
        ensures
            r matches Ok((request, fits)) && {
                &&& fits == (piece.width_spec() <= limit)
                &&& request.0 == n
                &&& request.1 == c
                &&& piece matches Contribution::Guards { items, .. } ==> request.2@ == items@
            },
    {
        let guards: &'a [G] = match piece {
            Contribution::Guards { items, .. } => *items,
            _ => &[],
        };
        Ok(((n, c, guards), piece.width() <= limit))
    };
    let result = shared.stage(&mut plan, &prepare);
    proof {
        let pieces = choose|p: Seq<Piece<'a, G>>|
            #[trigger] stage::admitted(before, plan, p, &prepare)
            && if result == Ok::<bool, TryFromIntError>(true) { stage::trace(p) == shared.slots() } else {
                &&& stage::trace(p).is_prefix_of(shared.slots())
                &&& stage::stopped(shared, stage::trace(p).len() as int, plan, &prepare, result)
            };
        if result != Ok::<bool, TryFromIntError>(true) {
            let at = stage::trace(pieces).len() as int;
            let part = choose|part: Piece<'a, G>|
                #[trigger] part.follows(shared, at) && stage::rejected(part, plan, &prepare, result);
            assert forall|i: int| 0 <= i < part.width_spec() implies
                !stage::too_large(#[trigger] part.slot(i)) by {
                assert(part.slot(i) == shared.slot(at + i));
            }
            assert(false);
        }
        assert(shared.slots().len() == guards@.len());
        if shared.width_spec() > 0 {
            assert(shared.slot(0) == Slot::<'a, G, (), ()>::Shared(0, &guards@[0]));
            assert(shared is Guards);
        }
        assert(plan.ordinals.primary@.len() == 0);
        assert(plan.ordinals.alternative@.len() == 0);
        assert forall|i: int| 0 <= i < pieces.len() implies
            #[trigger] encoded_piece(pieces, plan.parts@, claim, limit, i) by {
            assert(stage::accepted(before, plan, pieces, &prepare, i));
            let xs = pieces.map_values(|p: Piece<'a, G>| p.slots());
            assert(xs[i] == pieces[i].slots());
            first_in_piece(xs, i);
            let start = xs.take(i).flatten().len() as int;
            assert(xs[i][0] == pieces[i].slot(0));
            assert(xs.flatten() == stage::trace(pieces));
            assert(stage::trace(pieces)[start] == shared.slot(start));
            assert(pieces[i].slot(0) == shared.slot(start));
            assert(pieces[i] is Guards);
        }
        assert(exact_parts(guards, pieces, plan.parts@, claim, limit));
        let xs = pieces.map_values(|p: Piece<'a, G>| p.slots());
        assert forall|i: int| 0 <= i < xs.len() implies 0 < #[trigger] xs[i].len() <= limit by {
            assert(stage::accepted(before, plan, pieces, &prepare, i));
        }
        nonempty_pieces(xs);
        xs.lemma_flatten_length_le_mul(limit as int);
        xs.lemma_flatten_and_flatten_alt_are_equivalent();
        assert(guards@.len() <= pieces.len() * limit);
    }
    (plan, result)
}

spec fn arm_of(ordinals: Ordinals, alternate: bool) -> Seq<u32> {
    if alternate { ordinals.alternative@ } else { ordinals.primary@ }
}

/// Whatever the room in a part, a plan that succeeds returns the source ordinals of its own arm in order, and none in
/// the other arm.
fn staged_arm<'a, M>(items: &'a [Indexed<&'a M>], alternate: bool, limit: usize)
    -> (out: (stage::Plan<usize, u64>, Result<bool, TryFromIntError>))
    ensures
        out.1 == Ok::<bool, TryFromIntError>(true) ==> {
            &&& arm_of(out.0.ordinals, alternate).len() == items@.len()
            &&& arm_of(out.0.ordinals, !alternate).len() == 0
            &&& forall|i: int| 0 <= i < items@.len() ==>
                #[trigger] arm_of(out.0.ordinals, alternate)[i] == items@[i].0
        },
{
    let arm: Contribution<'a, (), M, ()> =
        if alternate { Contribution::Fallback(items) } else { Contribution::Primary(items) };
    let mut plan = stage::plan(Some(1u64));
    let prepare = |piece: &Contribution<'a, (), M, ()>, number: usize, _claim: Option<u64>|
        -> (r: Result<(usize, bool), TryFromIntError>)
        ensures r == Ok::<(usize, bool), TryFromIntError>((number, piece.width_spec() <= limit)),
    {
        Ok((number, piece.width() <= limit))
    };
    let result = arm.stage(&mut plan, &prepare);
    proof {
        if result == Ok::<bool, TryFromIntError>(true) {
            assert forall|i: int| 0 <= i < items@.len() implies
                #[trigger] arm_of(plan.ordinals, alternate)[i] == items@[i].0 by {
                if alternate {
                    assert(arm.slot(i) == Slot::<'a, (), M, ()>::Fallback(items@[i]));
                } else {
                    assert(arm.slot(i) == Slot::<'a, (), M, ()>::Primary(items@[i]));
                }
            }
        }
    }
    (plan, result)
}

}
