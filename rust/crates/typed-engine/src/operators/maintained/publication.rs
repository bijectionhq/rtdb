//! What a batch does to the answer that readers see.
//!
//! [`staged`] asks what every touched group shows next, and [`changes`] puts it beside what the group shows now. [`deltas`] tells the change of each touched group: the groups it showed leave and the groups it shows enter. It tells
//! nothing exactly where no shown group changed. [`Standing`] remembers that an overflow holds the answer back, and
//! [`BatchAnswer`] tells a caller everything that it has to know after a batch. The Verus area is `maintained_total`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_typed_model::maintained::Refusal;

/// What a maintained relation answers to one batch. Its caller needs no other question to go on.
#[must_use]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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

/// What a publication did to the answer, with its changes. They are reached only where the answer is readable, so a caller
/// cannot take a publication that is held back for one without changes.
#[must_use]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Published<D> {
    /// The answer is the new one, and the answer before it was readable.
    Continued(D),
    /// The answer is the new one, and an overflow held back the answer before it.
    Restored(D),
    /// A touched group has no representable answer. Nothing was told, every touched group stays touched, and nothing is
    /// readable until a later publication answers [`Self::Restored`].
    Held,
}

/// What a touched group shows after the batch.
pub(super) struct Update<'a, K, A> {
    pub key: &'a K,
    pub next: Option<A>,
    /// The group holds no row any more, so it leaves the state too.
    pub remove: bool,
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
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Default, Clone, Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Standing {
    withheld: bool,
}

#[cfg(verus_keep_ghost)]
verus! {
impl Standing {
    pub closed spec fn is_withheld(self) -> bool { self.withheld }
}

/// Whether two shown answers are equal.
pub(super) type Equals<A> = spec_fn(A, A) -> bool;

pub(super) open spec fn shown_equal<A, S: Fn(&A, &A) -> bool>(same: S) -> Equals<A> {
    |a: A, b: A| same.ensures((&a, &b), true)
}

/// The group shows the same as before.
pub(super) open spec fn unmoved<K, A>(step: Move<'_, K, A>, equal: Equals<A>) -> bool {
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
pub(super) open spec fn told_by<'a, K, A>(step: Move<'a, K, A>, equal: Equals<A>) -> Seq<Delta<'a, K, A>> {
    if unmoved(step, equal) {
        Seq::empty()
    } else {
        side(step.key, step.before, (-1) as i64) + side(step.key, step.after, 1)
    }
}

pub(super) open spec fn told<'a, K, A>(moves: Seq<Move<'a, K, A>>, equal: Equals<A>) -> Seq<Delta<'a, K, A>>
    decreases moves.len(),
{
    if moves.len() == 0 {
        Seq::empty()
    } else {
        told(moves.drop_last(), equal) + told_by(moves.last(), equal)
    }
}

/// Each of `updates` is what `stage` says of the touched group at its place.
pub(super) open spec fn stages<K, A, E, Stage: Fn(&K) -> Result<(Option<A>, bool), E>>(
    stage: Stage, touched: Seq<&K>, updates: Seq<Update<'_, K, A>>,
) -> bool {
    updates.len() == touched.len() && forall|i: int| 0 <= i < updates.len() ==> {
        let update = #[trigger] updates[i];
        update.key == touched[i] && call_ensures(stage, (touched[i],), Ok::<(Option<A>, bool), E>((update.next, update.remove)))
    }
}

/// Each of `moves` leads from what `shown` says of a group to what its update says.
pub(super) open spec fn leads<'a, K, A, E, Now: Fn(&K) -> Result<Option<&'a A>, E>>(
    shown: Now, updates: Seq<Update<'a, K, A>>, moves: Seq<Move<'a, K, A>>,
) -> bool {
    moves.len() == updates.len() && forall|i: int| 0 <= i < moves.len() ==> {
        let step = #[trigger] moves[i];
        step.key == updates[i].key && call_ensures(shown, (updates[i].key,), Ok::<Option<&'a A>, E>(step.before))
            && match step.after {
                Some(after) => updates[i].next == Some(*after),
                None => updates[i].next is None,
            }
    }
}

/// No group that shows another answer than before is left out.
pub(super) proof fn a_moved_group_is_told<K, A>(moves: Seq<Move<'_, K, A>>, equal: Equals<A>, i: int)
    requires 0 <= i < moves.len(), !unmoved(moves[i], equal),
    ensures exists|j: int| 0 <= j < told(moves, equal).len() && #[trigger] told(moves, equal)[j].key == moves[i].key,
    decreases moves.len(),
{
    let rest = moves.drop_last();
    let all = told(moves, equal);
    assert(all == told(rest, equal) + told_by(moves.last(), equal));
    if i == rest.len() {
        assert(moves.last() == moves[i]);
        let j = told(rest, equal).len() as int;
        assert(all[j] == told_by(moves[i], equal)[0]);
        assert(all[j].key == moves[i].key);
    } else {
        assert(rest[i] == moves[i]);
        a_moved_group_is_told(rest, equal, i);
        let j = choose|j: int| 0 <= j < told(rest, equal).len() && #[trigger] told(rest, equal)[j].key == rest[i].key;
        assert(all[j] == told(rest, equal)[j]);
        assert(all[j].key == moves[i].key);
    }
}

/// The deltas are empty exactly where every group shows the same as before.
pub(super) proof fn silence_means_no_change<K, A>(moves: Seq<Move<'_, K, A>>, equal: Equals<A>)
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

/// What `stage` says that each touched group shows next, in their order. A refusal of one group is the answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|key: &K| #[trigger] call_requires(stage, (key,)),
    ensures out matches Ok(updates) ==> stages(stage, touched@, updates@),
))]
pub(super) fn staged<'a, K, A, E, Stage: Fn(&K) -> Result<(Option<A>, bool), E>>(
    touched: &[&'a K], stage: Stage,
) -> Result<Vec<Update<'a, K, A>>, E> {
    let mut updates: Vec<Update<'a, K, A>> = Vec::with_capacity(touched.len());
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            forall|key: &K| #[trigger] call_requires(stage, (key,)),
            at <= touched@.len(),
            stages(stage, touched@.take(at as int), updates@),
        decreases touched@.len() - at,
    ))]
    while at < touched.len() {
        let key = touched[at];
        match stage(key) {
            Ok((next, remove)) => updates.push(Update { key, next, remove }),
            Err(refused) => return Err(refused),
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            let longer = touched@.take(at + 1);
            assert(longer[at as int] == key);
            assert forall|i: int| 0 <= i < at implies longer[i] == #[trigger] touched@.take(at as int)[i] by {}
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(touched@.take(at as int) =~= touched@); }
    Ok(updates)
}

/// The deltas that lead from what `shown` says of each updated group to its update. `same` says whether two shown answers
/// are equal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|key: &K| #[trigger] call_requires(shown, (key,)),
        forall|a: &A, b: &A| #[trigger] same.requires((a, b)),
        forall|a: &A, b: &A, said: bool| #[trigger] same.ensures((a, b), said) ==> said == shown_equal(same)(*a, *b),
    ensures
        out matches Ok(deltas) ==> exists|moves: Seq<Move<'a, K, A>>|
            #[trigger] leads(shown, updates@, moves) && deltas@ == told(moves, shown_equal(same)),
))]
pub(super) fn changes<'a, K, A, E, Now: Fn(&K) -> Result<Option<&'a A>, E>, S: Fn(&A, &A) -> bool>(
    updates: &'a [Update<'a, K, A>], shown: Now, same: S,
) -> Result<Vec<Delta<'a, K, A>>, E> {
    let mut moves: Vec<Move<'a, K, A>> = Vec::with_capacity(updates.len());
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            forall|key: &K| #[trigger] call_requires(shown, (key,)),
            at <= updates@.len(),
            leads(shown, updates@.take(at as int), moves@),
        decreases updates@.len() - at,
    ))]
    while at < updates.len() {
        let update = &updates[at];
        match shown(update.key) {
            Ok(before) => moves.push(Move { key: update.key, before, after: update.next.as_ref() }),
            Err(refused) => return Err(refused),
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            let longer = updates@.take(at + 1);
            assert(longer[at as int] == *update);
            assert forall|i: int| 0 <= i < at implies longer[i] == #[trigger] updates@.take(at as int)[i] by {}
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(updates@.take(at as int) =~= updates@); }
    #[cfg_attr(verus_keep_ghost, verus_spec(with Ghost(shown_equal(same))))]
    let told = deltas(&moves, same);
    Ok(told)
}

/// The deltas of the touched groups, in their order. `same` says whether two shown answers are equal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(equal): Ghost<Equals<A>>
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
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures final(self).is_withheld(), out is Held))]
    pub(super) fn withhold<D>(&mut self) -> Published<D> {
        self.withheld = true;
        Published::Held
    }

    /// The answer is readable from now on, and `changes` lead to it. It counts as restored exactly where it was held back.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            !final(self).is_withheld(),
            out == if old(self).is_withheld() { Published::Restored(changes) } else { Published::Continued(changes) },
    ))]
    pub(super) fn publish<D>(&mut self, changes: D) -> Published<D> {
        let restored = self.withheld;
        self.withheld = false;
        if restored { Published::Restored(changes) } else { Published::Continued(changes) }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<D> Published<D> {
    /// The answer to the batch that led to this publication.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == match self {
            Published::Continued(deltas) => BatchAnswer::Applied(deltas),
            Published::Restored(deltas) => BatchAnswer::Restored(deltas),
            Published::Held => BatchAnswer::Held,
        },
    ))]
    pub(super) fn answer(self) -> BatchAnswer<D> {
        match self {
            Published::Continued(deltas) => BatchAnswer::Applied(deltas),
            Published::Restored(deltas) => BatchAnswer::Restored(deltas),
            Published::Held => BatchAnswer::Held,
        }
    }

    /// The changes for an owner that cannot wait for a later publication, so that an answer that is held back is a refusal.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == match self {
            Published::Continued(deltas) => Ok(deltas),
            Published::Restored(deltas) => Ok(deltas),
            Published::Held => Err(Refusal::Overflow),
        },
    ))]
    pub fn readable(self) -> Result<D, Refusal> {
        match self {
            Published::Continued(deltas) | Published::Restored(deltas) => Ok(deltas),
            Published::Held => Err(Refusal::Overflow),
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
    use rtdb_typed_model::maintained::Refusal;
    use super::{changes, deltas, staged, Move, Published};

    #[test]
    fn only_a_readable_publication_hands_out_its_changes() {
        for published in [Published::Continued(()), Published::Restored(())] {
            assert_eq!(published.readable(), Ok::<(), Refusal>(()));
        }
        assert_eq!(Published::<()>::Held.readable(), Err(Refusal::Overflow));
    }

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

    #[test]
    fn every_touched_group_is_asked_and_told() {
        let shown = [Some(10), None, Some(30)];
        let next = |key: &usize| match *key {
            0 => Ok((Some(11), false)),
            1 => Ok((Some(20), false)),
            2 => Ok((None, true)),
            _ => Err("no such group"),
        };
        let updates = staged(&[&0, &1, &2], next).ok().unwrap();
        let deltas = changes(&updates, |key| shown.get(*key).map(Option::as_ref).ok_or("no such group"), |a, b| a == b);
        let told: Vec<_> = deltas.ok().unwrap().iter().map(|delta| (*delta.key, *delta.shown, delta.weight)).collect();
        assert_eq!(told, [(0, 10, -1), (0, 11, 1), (1, 20, 1), (2, 30, -1)]);
        assert_eq!(staged(&[&0, &7], next).err(), Some("no such group"));
    }
}
