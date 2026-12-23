//! What a batch does to the answer that readers see.
//!
//! [`deltas`] tells the change of each touched group: the groups it showed leave and the groups it shows enter. It tells
//! nothing exactly where no shown group changed. [`Standing`] remembers that an overflow holds the answer back, and
//! [`BatchAnswer`] tells a caller everything that it has to know after a batch. The Verus area is `maintained_total`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::counts::Refusal;

/// What a maintained relation answers to one batch. Its caller needs no other question to go on.
#[must_use]
#[cfg_attr(not(verus_keep_ghost), derive(Clone, Copy, Debug, PartialEq, Eq))]
pub enum BatchAnswer<D> {
    /// The batch is applied, and the answer was readable before it. The deltas are empty exactly where the shown groups
    /// stay equal.
    Applied(D),
    /// The batch is applied, and the answer is readable again after [`Self::Held`]. The deltas start from the last answer
    /// that was readable, so they may be empty.
    Restored(D),
    /// The batch is applied, and a shown group has no representable answer. The state is whole, and nothing is readable
    /// until a later batch answers [`Self::Restored`].
    Held,
    /// The state is not whole. It refuses every later batch and read, and its owner builds it again.
    Failed(Refusal),
}

/// Whether the answer that a publication replaces was readable.
#[cfg_attr(not(verus_keep_ghost), derive(Clone, Copy, Debug, PartialEq, Eq))]
pub enum Published {
    /// It was readable.
    Continued,
    /// An overflow held it back.
    Restored,
}

/// One group before and after a batch, where it is shown.
pub(super) struct Move<'a, K, A> {
    pub key: &'a K,
    pub before: Option<&'a A>,
    pub after: Option<&'a A>,
}

/// One group that leaves the answer (`-1`) or enters it (`1`).
pub(super) struct Delta<'a, K, A> {
    pub key: &'a K,
    pub shown: &'a A,
    pub weight: i64,
}

/// Whether an overflow holds the answer back.
#[cfg_attr(not(verus_keep_ghost), derive(Default))]
pub(super) struct Standing {
    withheld: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

impl Standing {
    pub closed spec fn is_withheld(self) -> bool { self.withheld }
}

/// The group shows the same as before.
pub(super) open spec fn unmoved<K, A>(step: Move<'_, K, A>, equal: spec_fn(A, A) -> bool) -> bool {
    match step.before {
        None => step.after is None,
        Some(before) => match step.after {
            None => false,
            Some(after) => equal(*before, *after),
        },
    }
}

pub(super) open spec fn side<'a, K, A>(key: &'a K, shown: Option<&'a A>, weight: i64) -> Seq<Delta<'a, K, A>> {
    match shown {
        Some(shown) => seq![Delta { key, shown, weight }],
        None => Seq::empty(),
    }
}

/// What one group tells: what it showed leaves, and then what it shows enters.
pub(super) open spec fn told_by<'a, K, A>(step: Move<'a, K, A>, equal: spec_fn(A, A) -> bool) -> Seq<Delta<'a, K, A>> {
    if unmoved(step, equal) {
        Seq::empty()
    } else {
        side(step.key, step.before, (-1) as i64) + side(step.key, step.after, 1)
    }
}

pub(super) open spec fn told<'a, K, A>(moves: Seq<Move<'a, K, A>>, equal: spec_fn(A, A) -> bool) -> Seq<Delta<'a, K, A>>
    decreases moves.len(),
{
    if moves.len() == 0 {
        Seq::empty()
    } else {
        told(moves.drop_last(), equal) + told_by(moves.last(), equal)
    }
}

/// The deltas are empty exactly where every group shows the same as before.
pub proof fn silence_means_no_change<K, A>(moves: Seq<Move<'_, K, A>>, equal: spec_fn(A, A) -> bool)
    ensures
        (told(moves, equal).len() == 0) == (forall|i: int| 0 <= i < moves.len() ==> unmoved(#[trigger] moves[i], equal)),
    decreases moves.len(),
{
    if moves.len() > 0 {
        let rest = moves.drop_last();
        silence_means_no_change(rest, equal);
        assert(told(moves, equal).len() == told(rest, equal).len() + told_by(moves.last(), equal).len());
        assert((told_by(moves.last(), equal).len() == 0) == unmoved(moves.last(), equal));
        assert(moves.last() == moves[moves.len() - 1]);
        if told(moves, equal).len() == 0 {
            assert forall|i: int| 0 <= i < moves.len() implies unmoved(#[trigger] moves[i], equal) by {
                if i < rest.len() { assert(rest[i] == moves[i]); }
            }
        }
        if forall|i: int| 0 <= i < moves.len() ==> unmoved(#[trigger] moves[i], equal) {
            assert forall|i: int| 0 <= i < rest.len() implies unmoved(#[trigger] rest[i], equal) by {
                assert(rest[i] == moves[i]);
            }
        }
    }
}

}

/// The deltas of the touched groups, in their order. `same` says whether two shown answers are equal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(equal): Ghost<spec_fn(A, A) -> bool>
    requires
        forall|a: &A, b: &A| #[trigger] same.requires((a, b)),
        forall|a: &A, b: &A, said: bool| #[trigger] same.ensures((a, b), said) ==> said == equal(*a, *b),
    ensures
        out@ == told(moves@, equal),
        (out@.len() == 0) == (forall|i: int| 0 <= i < moves@.len() ==> unmoved(#[trigger] moves@[i], equal)),
))]
pub(super) fn deltas<'a, K, A, S: Fn(&A, &A) -> bool>(moves: &[Move<'a, K, A>], same: S) -> Vec<Delta<'a, K, A>> {
    let mut out: Vec<Delta<'a, K, A>> = Vec::new();
    let mut at: usize = 0;
    #[cfg(verus_keep_ghost)]
    proof! { assert(moves@.take(0) =~= Seq::empty()); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            forall|a: &A, b: &A| #[trigger] same.requires((a, b)),
            forall|a: &A, b: &A, said: bool| #[trigger] same.ensures((a, b), said) ==> said == equal(*a, *b),
            at <= moves@.len(),
            out@ == told(moves@.take(at as int), equal),
        decreases moves@.len() - at,
    ))]
    while at < moves.len() {
        let step = &moves[at];
        let quiet = match step.before {
            None => step.after.is_none(),
            Some(before) => match step.after {
                None => false,
                Some(after) => same(before, after),
            },
        };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost earlier = out@; }
        if !quiet {
            if let Some(shown) = step.before { out.push(Delta { key: step.key, shown, weight: -1 }); }
            if let Some(shown) = step.after { out.push(Delta { key: step.key, shown, weight: 1 }); }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            let longer = moves@.take(at + 1);
            assert(longer.drop_last() =~= moves@.take(at as int));
            assert(longer.last() == *step);
            assert(quiet == unmoved(*step, equal));
            assert(out@ =~= earlier + told_by(*step, equal));
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(moves@.take(at as int) =~= moves@);
        silence_means_no_change(moves@, equal);
    }
    out
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Standing {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.is_withheld()))]
    pub(super) fn withheld(&self) -> bool { self.withheld }

    /// A group has no representable answer, so readers see none until the next publication.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures final(self).is_withheld()))]
    pub(super) fn withhold(&mut self) { self.withheld = true; }

    /// The answer is readable from now on. It counts as restored exactly where it was held back.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures !final(self).is_withheld(), (out is Restored) == old(self).is_withheld(),
    ))]
    pub(super) fn publish(&mut self) -> Published {
        let restored = self.withheld;
        self.withheld = false;
        if restored { Published::Restored } else { Published::Continued }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Published {
    /// The answer to the batch that led to this publication.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == match self {
            Published::Continued => BatchAnswer::Applied(deltas),
            Published::Restored => BatchAnswer::Restored(deltas),
        },
    ))]
    pub(super) fn with<D>(self, deltas: D) -> BatchAnswer<D> {
        match self {
            Published::Continued => BatchAnswer::Applied(deltas),
            Published::Restored => BatchAnswer::Restored(deltas),
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<D> BatchAnswer<D> {
    /// Whether the state has to be built again.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*self is Failed)))]
    pub(super) fn is_failed(&self) -> bool {
        match self {
            BatchAnswer::Failed(_) => true,
            BatchAnswer::Applied(_) | BatchAnswer::Restored(_) | BatchAnswer::Held => false,
        }
    }

    /// The deltas for an owner that cannot wait for a later batch, so that an answer that is held back is a refusal.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == match self {
            BatchAnswer::Applied(deltas) => Ok(deltas),
            BatchAnswer::Restored(deltas) => Ok(deltas),
            BatchAnswer::Held => Err(Refusal::Overflow),
            BatchAnswer::Failed(refusal) => Err(refusal),
        },
    ))]
    pub(super) fn settled(self) -> Result<D, Refusal> {
        match self {
            BatchAnswer::Applied(deltas) => Ok(deltas),
            BatchAnswer::Restored(deltas) => Ok(deltas),
            BatchAnswer::Held => Err(Refusal::Overflow),
            BatchAnswer::Failed(refusal) => Err(refusal),
        }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::{Move, deltas};

    #[test]
    fn a_group_tells_its_change_and_an_equal_answer_tells_nothing() {
        let told = |before: Option<i32>, after: Option<i32>| {
            let moves = [Move { key: &'k', before: before.as_ref(), after: after.as_ref() }];
            deltas(&moves, |a, b| a == b).iter().map(|delta| (*delta.shown, delta.weight)).collect::<Vec<_>>()
        };
        assert_eq!(told(None, None), []);
        assert_eq!(told(Some(1), Some(1)), []);
        assert_eq!(told(None, Some(1)), [(1, 1)]);
        assert_eq!(told(Some(1), None), [(1, -1)]);
        assert_eq!(told(Some(1), Some(2)), [(1, -1), (2, 1)]);
    }
}
