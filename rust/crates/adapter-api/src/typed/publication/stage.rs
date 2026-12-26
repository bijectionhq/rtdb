//! Ordered admission of bounded publication parts.
#![allow(unexpected_cfgs)]

use super::contribution::{Contribution, Ordinals};
use std::num::TryFromIntError;
#[cfg(verus_keep_ghost)]
use super::contribution::Slot;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A claim travels with the first accepted part. Its wire representation
/// and the encoder belong to the client.
pub(super) struct Plan<R, C> {
    pub(super) claim: Option<C>,
    pub(super) parts: Vec<R>,
    pub(super) ordinals: Ordinals,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.claim == claim, out.parts@.len() == 0,
    out.ordinals.primary@.len() == 0, out.ordinals.alternative@.len() == 0,
))]
pub(super) fn plan<R, C>(claim: Option<C>) -> Plan<R, C> {
    Plan {
        claim,
        parts: Vec::new(),
        ordinals: Ordinals { primary: Vec::new(), alternative: Vec::new() },
    }
}

#[cfg(verus_keep_ghost)]
verus! {
impl<'a, G, M, N> Contribution<'a, G, M, N> {
    pub(super) open spec fn slots(&self) -> Seq<Slot<'a, G, M, N>> {
        Seq::new(self.width_spec(), |i: int| self.slot(i))
    }
}

pub(super) open spec fn trace<'a, G, M, N>(pieces: Seq<Contribution<'a, G, M, N>>) -> Seq<Slot<'a, G, M, N>> {
    pieces.map_values(|p: Contribution<'a, G, M, N>| p.slots()).flatten()
}

pub(super) open spec fn accepted<'a, G, M, N, R, C, E, F: Fn(&Contribution<'a, G, M, N>, usize, Option<C>) -> Result<(R, bool), E>>(
    before: Plan<R, C>, after: Plan<R, C>, pieces: Seq<Contribution<'a, G, M, N>>, prepare: &F, i: int,
) -> bool {
    let n = before.parts@.len();
    &&& pieces[i].valid()
    &&& pieces[i].width_spec() > 0
    &&& n + i <= usize::MAX
    &&& prepare.ensures(
        (&pieces[i], (n + i) as usize, if i == 0 { before.claim } else { None }),
        Ok((after.parts@[n + i], true)),
    )
}

/// One request per nonempty, accepted piece, in order. The encoder's
/// own contract relates the exact piece, part number and claim to the
/// request. No global encoding or success assumption is required.
pub(super) open spec fn admitted<'a, G, M, N, R, C, E, F: Fn(&Contribution<'a, G, M, N>, usize, Option<C>) -> Result<(R, bool), E>>(
    before: Plan<R, C>, after: Plan<R, C>, pieces: Seq<Contribution<'a, G, M, N>>, prepare: &F,
) -> bool {
    let n = before.parts@.len();
    &&& after.parts@.len() == n + pieces.len()
    &&& after.parts@.take(n as int) == before.parts@
    &&& after.claim == if pieces.len() == 0 { before.claim } else { None }
    &&& forall|i: int| 0 <= i < pieces.len() ==> #[trigger] accepted(before, after, pieces, prepare, i)
}

pub(super) open spec fn too_large<G, M, N>(slot: Slot<'_, G, M, N>) -> bool {
    match slot {
        Slot::Primary((i, _)) | Slot::Fallback((i, _)) => i > u32::MAX,
        Slot::Shared(i, _) => i > u32::MAX,
        _ => false,
    }
}

/// A non-fitting singleton is the only envelope refusal. An encoder
/// error keeps its value. Conversion errors require an accepted part
/// with an unrepresentable source index.
pub(super) open spec fn rejected<'a, G, M, N, R, C, E, F: Fn(&Contribution<'a, G, M, N>, usize, Option<C>) -> Result<(R, bool), E>>(
    part: Contribution<'a, G, M, N>, after: Plan<R, C>, prepare: &F, result: Result<bool, E>,
) -> bool {
    let args = (&part, after.parts@.len() as usize, after.claim);
    &&& 0 < part.width_spec()
    &&& after.parts@.len() <= usize::MAX
    &&& match result {
        Ok(false) => part.width_spec() == 1
            && exists|request: R| #[trigger] prepare.ensures(args, Ok((request, false))),
        Err(e) => prepare.ensures(args, Err(e)) || {
            &&& exists|request: R| #[trigger] prepare.ensures(args, Ok((request, true)))
            &&& exists|i: int| 0 <= i < part.width_spec() && too_large(#[trigger] part.slot(i))
        },
        _ => false,
    }
}

pub(super) open spec fn stopped<'a, G, M, N, R, C, E, F: Fn(&Contribution<'a, G, M, N>, usize, Option<C>) -> Result<(R, bool), E>>(
    source: Contribution<'a, G, M, N>, at: int, after: Plan<R, C>, prepare: &F, result: Result<bool, E>,
) -> bool {
    exists|part: Contribution<'a, G, M, N>| #[trigger] part.follows(source, at)
        && rejected(part, after, prepare, result)
}

pub(super) open spec fn staged<'a, G, M, N, R, C, E, F: Fn(&Contribution<'a, G, M, N>, usize, Option<C>) -> Result<(R, bool), E>>(
    source: Contribution<'a, G, M, N>, before: Plan<R, C>, after: Plan<R, C>, prepare: &F, result: Result<bool, E>,
) -> bool {
    exists|pieces: Seq<Contribution<'a, G, M, N>>| #[trigger] admitted(before, after, pieces, prepare)
        && if result == Ok(true) { trace(pieces) == source.slots() } else {
            &&& trace(pieces).is_prefix_of(source.slots())
            &&& stopped(source, trace(pieces).len() as int, after, prepare, result)
        }
}

proof fn stop_here<'a, G, M, N, R, C, E, F: Fn(&Contribution<'a, G, M, N>, usize, Option<C>) -> Result<(R, bool), E>>(
    part: Contribution<'a, G, M, N>, before: Plan<R, C>, after: Plan<R, C>, prepare: &F, result: Result<bool, E>,
)
    requires part.valid(), before.parts == after.parts, before.claim == after.claim,
        rejected(part, after, prepare, result),
    ensures staged(part, before, after, prepare, result),
{
    let empty = Seq::<Contribution<'a, G, M, N>>::empty();
    assert(after.parts@.take(after.parts@.len() as int) =~= before.parts@);
    assert(admitted(before, after, empty, prepare));
    assert(trace(empty) =~= Seq::<Slot<'a, G, M, N>>::empty());
    assert(part.follows(part, 0));
    assert(stopped(part, 0, after, prepare, result));
}

proof fn stop_within<'a, G, M, N, R, C, E, F: Fn(&Contribution<'a, G, M, N>, usize, Option<C>) -> Result<(R, bool), E>>(
    source: Contribution<'a, G, M, N>, child: Contribution<'a, G, M, N>, start: int, at: int,
    after: Plan<R, C>, prepare: &F, result: Result<bool, E>,
)
    requires child.follows(source, start), stopped(child, at, after, prepare, result),
    ensures stopped(source, start + at, after, prepare, result),
{
    let part = choose|p: Contribution<'a, G, M, N>| #[trigger] p.follows(child, at) && rejected(p, after, prepare, result);
    assert forall|i: int| 0 <= i < part.width_spec() implies
        #[trigger] part.slot(i) == source.slot(start + at + i) by {
        assert(part.slot(i) == child.slot(at + i));
    }
    assert(part.follows(source, start + at));
}

/// Successful splitting can never change either edit map, including the
/// positions of deadlines. A shared guard needs no entry in either map.
pub(super) open spec fn recorded<'a, G, M, N>(part: Contribution<'a, G, M, N>, before: Ordinals, after: Ordinals) -> bool {
    let n = part.width_spec();
    let p = before.primary@.len();
    let a = before.alternative@.len();
    &&& after.primary@.len() == p + if part is Primary { n } else { 0 }
    &&& after.alternative@.len() == a + if part is Fallback { n } else { 0 }
    &&& after.primary@.take(p as int) == before.primary@
    &&& after.alternative@.take(a as int) == before.alternative@
    &&& forall|i: int| 0 <= i < n ==> match #[trigger] part.slot(i) {
        Slot::Primary((ordinal, _)) => after.primary@[p + i] == ordinal,
        Slot::Fallback((ordinal, _)) => after.alternative@[a + i] == ordinal,
        Slot::Shared(ordinal, _) => 0 <= ordinal <= u32::MAX,
        Slot::Condition(_) | Slot::Named(_) => true,
    }
}

proof fn combine_maps<'a, G, M, N>(
    source: Contribution<'a, G, M, N>, left: Contribution<'a, G, M, N>, right: Contribution<'a, G, M, N>,
    before: Ordinals, middle: Ordinals, after: Ordinals,
)
    requires
        left.follows(source, 0), right.follows(source, left.width_spec() as int),
        0 < left.width_spec(), 0 < right.width_spec(),
        left.width_spec() + right.width_spec() == source.width_spec(),
        recorded(left, before, middle), recorded(right, middle, after),
    ensures recorded(source, before, after),
{
    let p = before.primary@.len();
    let a = before.alternative@.len();
    let pm = middle.primary@.len();
    let am = middle.alternative@.len();
    assert(left.slot(0) == source.slot(0));
    assert(right.slot(0) == source.slot(left.width_spec() as int));
    assert forall|i: int| 0 <= i < pm implies after.primary@[i] == middle.primary@[i] by {
        assert(after.primary@.take(pm as int)[i] == middle.primary@[i]);
    }
    assert forall|i: int| 0 <= i < am implies after.alternative@[i] == middle.alternative@[i] by {
        assert(after.alternative@.take(am as int)[i] == middle.alternative@[i]);
    }
    assert(after.primary@.take(p as int) =~= before.primary@);
    assert(after.alternative@.take(a as int) =~= before.alternative@);
    assert forall|i: int| 0 <= i < source.width_spec() implies match #[trigger] source.slot(i) {
        Slot::Primary((ordinal, _)) => after.primary@[p + i] == ordinal,
        Slot::Fallback((ordinal, _)) => after.alternative@[a + i] == ordinal,
        Slot::Shared(ordinal, _) => 0 <= ordinal <= u32::MAX,
        Slot::Condition(_) | Slot::Named(_) => true,
    } by {
        if i < left.width_spec() {
            assert(left.slot(i) == source.slot(i));
        } else {
            assert(right.slot(i - left.width_spec()) == source.slot(i));
        }
    }
}

proof fn combine<'a, G, M, N, R, C, E, F: Fn(&Contribution<'a, G, M, N>, usize, Option<C>) -> Result<(R, bool), E>>(
    source: Contribution<'a, G, M, N>, left: Contribution<'a, G, M, N>, right: Contribution<'a, G, M, N>,
    before: Plan<R, C>, middle: Plan<R, C>, after: Plan<R, C>, prepare: &F, result: Result<bool, E>,
)
    requires
        left.follows(source, 0), right.follows(source, left.width_spec() as int),
        left.width_spec() + right.width_spec() == source.width_spec(),
        staged(left, before, middle, prepare, Ok(true)),
        staged(right, middle, after, prepare, result),
    ensures staged(source, before, after, prepare, result),
{
    let l = choose|p: Seq<Contribution<'a, G, M, N>>| #[trigger] admitted(before, middle, p, prepare)
        && trace(p) == left.slots();
    let r = choose|p: Seq<Contribution<'a, G, M, N>>| #[trigger] admitted(middle, after, p, prepare)
        && if result == Ok(true) { trace(p) == right.slots() } else {
            &&& trace(p).is_prefix_of(right.slots())
            &&& stopped(right, trace(p).len() as int, after, prepare, result)
        };
    assert(admitted(before, middle, l, prepare));
    assert(admitted(middle, after, r, prepare));
    let both = l + r;
    let n = before.parts@.len();
    assert(after.parts@.take(n as int) =~= before.parts@) by {
        assert forall|i: int| 0 <= i < n implies after.parts@[i] == before.parts@[i] by {
            assert(after.parts@.take(middle.parts@.len() as int)[i] == middle.parts@[i]);
            assert(middle.parts@.take(n as int)[i] == before.parts@[i]);
        }
    }
    assert forall|i: int| 0 <= i < both.len() implies #[trigger] accepted(before, after, both, prepare, i) by {
        if i < l.len() {
            assert(both[i] == l[i]);
            assert(accepted(before, middle, l, prepare, i));
            assert(after.parts@.take(middle.parts@.len() as int)[n + i] == middle.parts@[n + i]);
        } else {
            assert(both[i] == r[i - l.len()]);
            assert(accepted(middle, after, r, prepare, i - l.len()));
        }
    }
    assert(after.parts@.len() == n + both.len());
    assert(after.claim == if both.len() == 0 { before.claim } else { None });
    assert(admitted(before, after, both, prepare));
    let xs = l.map_values(|p: Contribution<'a, G, M, N>| p.slots());
    let ys = r.map_values(|p: Contribution<'a, G, M, N>| p.slots());
    assert(both.map_values(|p: Contribution<'a, G, M, N>| p.slots()) =~= xs + ys);
    vstd::seq_lib::lemma_flatten_concat(xs, ys);
    assert(trace(both) == trace(l) + trace(r));
    assert(source.slots() =~= left.slots() + right.slots());
    if result != Ok(true) {
        stop_within(source, right, left.width_spec() as int, trace(r).len() as int, after, prepare, result);
        assert(trace(both).is_prefix_of(source.slots()));
    }
}
}

impl<'a, G, M, N> Contribution<'a, G, M, N> {
    /// Try a whole part first. A rejected split parent consumes neither
    /// the claim nor the part number. Visit the left half to completion
    /// before offering the right half to the encoder.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            self.valid(),
            forall|p: &Contribution<'a, G, M, N>, i: usize, c: Option<C>| #[trigger] prepare.requires((p, i, c)),
        ensures
            staged(*self, *old(plan), *final(plan), prepare, out),
            out == Ok(true) ==> recorded(*self, old(plan).ordinals, final(plan).ordinals),
        decreases self.width_spec(),
    ))]
    pub(super) fn stage<R, C: Copy, E: From<TryFromIntError>, F: Fn(&Self, usize, Option<C>) -> Result<(R, bool), E>>(
        &self, plan: &mut Plan<R, C>, prepare: &F,
    ) -> Result<bool, E> {
        #[cfg(verus_keep_ghost)]
        proof! {
            let empty = Seq::<Contribution<'a, G, M, N>>::empty();
            assert(plan.parts@.take(plan.parts@.len() as int) =~= plan.parts@);
            assert(admitted(*plan, *plan, empty, prepare));
            assert(trace(empty) =~= Seq::<Slot<'a, G, M, N>>::empty());
            if self.width_spec() == 0 {
                assert(trace(empty) =~= self.slots());
                assert(staged(*self, *plan, *plan, prepare, Ok(true)));
                assert(plan.ordinals.primary@.take(plan.ordinals.primary@.len() as int) =~= plan.ordinals.primary@);
                assert(plan.ordinals.alternative@.take(plan.ordinals.alternative@.len() as int) =~= plan.ordinals.alternative@);
            }
        }
        if self.width() == 0 {
            return Ok(true);
        }
        let attempt = prepare(self, plan.parts.len(), plan.claim);
        #[cfg(verus_keep_ghost)]
        proof! {
            if let Err(e) = &attempt {
                stop_here(*self, *old(plan), *plan, prepare, Err(*e));
            }
        }
        let (request, fits) = attempt?;
        if fits {
            let converted = self.ordinals(&mut plan.ordinals);
            #[cfg(verus_keep_ghost)]
            proof! {
                if converted.is_err() {
                    let i = match self {
                        Self::Primary(_) => plan.ordinals.primary@.len() - old(plan).ordinals.primary@.len(),
                        Self::Fallback(_) => plan.ordinals.alternative@.len() - old(plan).ordinals.alternative@.len(),
                        _ => self.width_spec() - 1,
                    };
                    assert(0 <= i < self.width_spec() && too_large(self.slot(i)));
                    assert forall|e: E| #[trigger] staged(*self, *old(plan), *plan, prepare, Err(e)) by {
                        stop_here(*self, *old(plan), *plan, prepare, Err(e));
                    }
                }
            }
            converted?;
            plan.claim = None;
            plan.parts.push(request);
            #[cfg(verus_keep_ghost)]
            proof! {
                let one = seq![*self];
                assert(plan.parts@.take(old(plan).parts@.len() as int) =~= old(plan).parts@);
                assert(accepted(*old(plan), *plan, one, prepare, 0));
                assert(admitted(*old(plan), *plan, one, prepare));
                let xs = one.map_values(|p: Contribution<'a, G, M, N>| p.slots());
                xs.lemma_flatten_one_element();
                assert(trace(one) == self.slots());
                let before = &old(plan).ordinals;
                let after = &plan.ordinals;
                let p = before.primary@.len();
                let a = before.alternative@.len();
                assert(after.primary@.take(p as int) =~= before.primary@);
                assert(after.alternative@.take(a as int) =~= before.alternative@);
                assert forall|i: int| 0 <= i < self.width_spec() implies match #[trigger] self.slot(i) {
                    Slot::Primary((ordinal, _)) => after.primary@[p + i] == ordinal,
                    Slot::Fallback((ordinal, _)) => after.alternative@[a + i] == ordinal,
                    Slot::Shared(ordinal, _) => 0 <= ordinal <= u32::MAX,
                    Slot::Condition(_) | Slot::Named(_) => true,
                } by { }
            }
            return Ok(true);
        }
        let Some((left, right)) = self.split() else {
            #[cfg(verus_keep_ghost)]
            proof! { stop_here(*self, *old(plan), *plan, prepare, Ok(false)); }
            return Ok(false);
        };
        let success = left.stage(plan, prepare);
        #[cfg(verus_keep_ghost)]
        proof! {
            if success != Ok(true) {
                let pieces = choose|p: Seq<Contribution<'a, G, M, N>>| #[trigger] admitted(*old(plan), *plan, p, prepare)
                    && trace(p).is_prefix_of(left.slots())
                    && stopped(left, trace(p).len() as int, *plan, prepare, success);
                stop_within(*self, left, 0, trace(pieces).len() as int, *plan, prepare, success);
                assert(self.slots() =~= left.slots() + right.slots());
                assert(trace(pieces).is_prefix_of(self.slots()));
                assert(staged(*self, *old(plan), *plan, prepare, success));
            }
        }
        if !success? {
            return Ok(false);
        }
        #[cfg(verus_keep_ghost)]
        let middle = verus_exec_expr!(Ghost(*plan));
        let result = right.stage(plan, prepare);
        #[cfg(verus_keep_ghost)]
        proof! {
            combine(*self, left, right, *old(plan), middle@, *plan, prepare, result);
            if result == Ok(true) {
                combine_maps(*self, left, right, old(plan).ordinals, middle@.ordinals, plan.ordinals);
            }
        }
        result
    }
}

/// Only a measured, fitting claim can add a request after the ordinary sections.
/// A claim already carried by a section leaves no attempt, as does a submission without a claim.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match attempt {
        None => out == Ok(true) && final(parts)@ == old(parts)@,
        Some(Err(error)) => out == Err(error) && final(parts)@ == old(parts)@,
        Some(Ok((_, false))) => out == Ok(false) && final(parts)@ == old(parts)@,
        Some(Ok((request, true))) => out == Ok(true) && final(parts)@ == old(parts)@.push(request),
    },
))]
pub(super) fn finish_claim<R, E>(
    parts: &mut Vec<R>, attempt: Option<Result<(R, bool), E>>,
) -> Result<bool, E> {
    match attempt {
        None => Ok(true),
        Some(Err(error)) => Err(error),
        Some(Ok((_, false))) => Ok(false),
        Some(Ok((request, true))) => {
            parts.push(request);
            Ok(true)
        }
    }
}
