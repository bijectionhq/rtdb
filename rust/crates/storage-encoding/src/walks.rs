//! One walk over what a caller holds: a step sees every item once and in order.
//!
//! A loop says nothing in a proof before its own invariant is written. These functions say it once, each with one contract, and
//! the step of the caller is the closure that it passes:
//!
//! - [`visit`]: a step for every item.
//! - [`each`]: the same for a step that can refuse. The first refusal ends the walk.
//! - [`sift`]: what a judge keeps of the items, up to the first refusal.
//! - [`find`]: the first answer that a judge gives.
//! - [`run_where`], [`run_on`]: the one step that a rule asked for.
//!
//! The caller names the step and has no branch of its own, so no item is left out and none comes twice.
//! `verification/verus/item_walks` mounts this file. Its laws say what a caller holds whose step keeps a rule.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::iter::IteratorSpec};

#[cfg(verus_keep_ghost)]
verus! {

/// `one` took `start` to `end` with `item`, and answered `out`.
#[verifier::prophetic]
pub open spec fn did<S, T, R, F: Fn(&mut S, T) -> R>(one: F, start: S, item: T, end: S, out: R) -> bool {
    exists|state: &mut S| *state == start && *final(state) == end && #[trigger] call_ensures(one, (state, item), out)
}

/// The step at place `at` took the state there to the next one, and answered `out`.
#[verifier::prophetic]
pub open spec fn passed<S, T, R, F: Fn(&mut S, T) -> R>(one: F, states: Seq<S>, items: Seq<T>, at: int, out: R) -> bool {
    did(one, states[at], items[at], states[at + 1], out)
}

/// `states` are what the walk over `items` went through: the first is where it began, and each item led to the next.
#[verifier::prophetic]
pub open spec fn walked<S, T, R, F: Fn(&mut S, T) -> R>(one: F, states: Seq<S>, items: Seq<T>, start: S, out: R) -> bool {
    &&& states.len() == items.len() + 1
    &&& states[0] == start
    &&& forall|at: int| 0 <= at < items.len() ==> #[trigger] passed(one, states, items, at, out)
}

/// `judge` gave each item the answer that stands at its place.
pub open spec fn judged<T, K, E, F: Fn(T) -> Result<Option<K>, E>>(judge: F, answers: Seq<Option<K>>, items: Seq<T>) -> bool {
    &&& answers.len() == items.len()
    &&& forall|at: int| 0 <= at < items.len() ==> call_ensures(judge, (items[at],), Ok(#[trigger] answers[at]))
}

/// What the answers keep, in their order.
#[verifier::opaque]
pub open spec fn kept<K>(answers: Seq<Option<K>>) -> Seq<K>
    decreases answers.len(),
{
    if answers.len() == 0 {
        Seq::empty()
    } else {
        match answers.last() {
            Some(row) => kept(answers.drop_last()).push(row),
            None => kept(answers.drop_last()),
        }
    }
}

/// `judge` had no answer for any of the first `count` items.
pub open spec fn silent<T, R, F: Fn(T) -> Option<R>>(judge: F, items: Seq<T>, count: int) -> bool {
    forall|at: int| 0 <= at < count ==> call_ensures(judge, (#[trigger] items[at],), None)
}

}

/// Runs `one` for every item, in order. `state` goes from item to item.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        items.obeys_prophetic_iter_laws(),
        items.decrease() is Some,
        forall|held: &mut S, item: I::Item| #[trigger] call_requires(one, (held, item)),
    ensures
        exists|states: Seq<S>| #[trigger] walked(one, states, items.remaining(), *old(state), ())
            && states.last() == *final(state),
))]
pub fn visit<S, I: Iterator, F: Fn(&mut S, I::Item)>(state: &mut S, items: I, one: F) {
    let mut rest = items;
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = IteratorSpec::remaining(&rest);
        let ghost mut states = seq![*state];
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            all == items.remaining(),
            1 <= states.len() <= all.len() + 1,
            walked(one, states, all.take(states.len() - 1), *old(state), ()),
            states.last() == *state,
            IteratorSpec::remaining(&rest) == all.skip(states.len() - 1),
            IteratorSpec::obeys_prophetic_iter_laws(&rest),
            IteratorSpec::decrease(&rest) is Some,
            forall|held: &mut S, item: I::Item| #[trigger] call_requires(one, (held, item)),
        decreases IteratorSpec::decrease(&rest)->Some_0,
    ))]
    loop {
        let Some(item) = rest.next() else {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(states.len() == all.len() + 1);
                assert(all.take(states.len() - 1) =~= all);
            }
            return;
        };
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost at = states.len() - 1;
            let ghost given = item;
            let ghost before = *state;
        }
        one(state, item);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(given == all[at]);
            assert(did(one, before, given, *state, ()));
            let next = states.push(*state);
            let seen = all.take(at + 1);
            assert forall|i: int| 0 <= i < seen.len() implies #[trigger] passed(one, next, seen, i, ()) by {
                if i < at { assert(passed(one, states, all.take(at), i, ())); }
            }
            states = next;
            assert(all.skip(at).drop_first() =~= all.skip(at + 1));
        }
    }
}

/// Runs `one` for every item, in order, and ends at the first refusal. `state` stands then as that step left it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        items.obeys_prophetic_iter_laws(),
        items.decrease() is Some,
        forall|held: &mut S, item: I::Item| #[trigger] call_requires(one, (held, item)),
    ensures
        out is Ok ==> exists|states: Seq<S>| #[trigger] walked(one, states, items.remaining(), *old(state), Ok::<(), E>(()))
            && states.last() == *final(state),
        out is Err ==> exists|states: Seq<S>| {
            &&& 1 <= states.len() <= items.remaining().len()
            &&& #[trigger] walked(one, states, items.remaining().take(states.len() - 1), *old(state), Ok::<(), E>(()))
            &&& did(one, states.last(), items.remaining()[states.len() - 1], *final(state), out)
        },
))]
#[allow(clippy::question_mark, reason = "`?` converts the error, and the contract speaks of the error itself.")]
pub fn each<S, E, I: Iterator, F: Fn(&mut S, I::Item) -> Result<(), E>>(state: &mut S, items: I, one: F) -> Result<(), E> {
    let mut rest = items;
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = IteratorSpec::remaining(&rest);
        let ghost mut states = seq![*state];
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            all == items.remaining(),
            1 <= states.len() <= all.len() + 1,
            walked(one, states, all.take(states.len() - 1), *old(state), Ok::<(), E>(())),
            states.last() == *state,
            IteratorSpec::remaining(&rest) == all.skip(states.len() - 1),
            IteratorSpec::obeys_prophetic_iter_laws(&rest),
            IteratorSpec::decrease(&rest) is Some,
            forall|held: &mut S, item: I::Item| #[trigger] call_requires(one, (held, item)),
        decreases IteratorSpec::decrease(&rest)->Some_0,
    ))]
    loop {
        let Some(item) = rest.next() else {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(states.len() == all.len() + 1);
                assert(all.take(states.len() - 1) =~= all);
            }
            return Ok(());
        };
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost at = states.len() - 1;
            let ghost given = item;
            let ghost before = *state;
        }
        let told = one(state, item);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(given == all[at]);
            assert(did(one, before, given, *state, told));
        }
        if told.is_err() { return told; }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(told is Ok);
            let u = told->Ok_0;
            assert(u == ());
            assert(told == Ok::<(), E>(()));
            let next = states.push(*state);
            let seen = all.take(at + 1);
            assert forall|i: int| 0 <= i < seen.len() implies #[trigger] passed(one, next, seen, i, Ok::<(), E>(())) by {
                if i < at { assert(passed(one, states, all.take(at), i, Ok::<(), E>(()))); }
            }
            states = next;
            assert(all.skip(at).drop_first() =~= all.skip(at + 1));
        }
    }
}

/// What `judge` keeps of the items, in their order. The first item that it refuses ends the walk, and none behind it is judged.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        items.obeys_prophetic_iter_laws(),
        items.decrease() is Some,
        forall|item: I::Item| #[trigger] call_requires(judge, (item,)),
    ensures match out {
        Ok(rows) => exists|answers: Seq<Option<K>>|
            #[trigger] judged(judge, answers, items.remaining()) && rows@ == kept(answers),
        Err(error) => exists|answers: Seq<Option<K>>| {
            &&& answers.len() < items.remaining().len()
            &&& #[trigger] judged(judge, answers, items.remaining().take(answers.len() as int))
            &&& call_ensures(judge, (items.remaining()[answers.len() as int],), Err(error))
        },
    },
))]
pub fn sift<K, E, I: Iterator, F: Fn(I::Item) -> Result<Option<K>, E>>(items: I, judge: F) -> Result<Vec<K>, E> {
    let mut rest = items;
    let mut rows: Vec<K> = Vec::new();
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = IteratorSpec::remaining(&rest);
        let ghost mut answers: Seq<Option<K>> = Seq::empty();
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(rows@ == kept(answers)) by { reveal(kept); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            all == items.remaining(),
            answers.len() <= all.len(),
            judged(judge, answers, all.take(answers.len() as int)),
            rows@ == kept(answers),
            IteratorSpec::remaining(&rest) == all.skip(answers.len() as int),
            IteratorSpec::obeys_prophetic_iter_laws(&rest),
            IteratorSpec::decrease(&rest) is Some,
            forall|item: I::Item| #[trigger] call_requires(judge, (item,)),
        decreases IteratorSpec::decrease(&rest)->Some_0,
    ))]
    loop {
        let Some(item) = rest.next() else {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(answers.len() == all.len());
                assert(all.take(answers.len() as int) =~= all);
            }
            return Ok(rows);
        };
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost at = answers.len() as int;
            let ghost given = item;
        }
        let told = judge(item);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(given == all[at]);
            assert(call_ensures(judge, (all[at],), told));
        }
        match told {
            Err(error) => return Err(error),
            Ok(answer) => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    let next = answers.push(answer);
                    let seen = all.take(at + 1);
                    assert forall|i: int| 0 <= i < seen.len() implies call_ensures(judge, (seen[i],), Ok(#[trigger] next[i])) by {
                        if i < at {
                            assert(all.take(at)[i] == seen[i]);
                            assert(next[i] == answers[i]);
                        }
                    }
                    assert(next.drop_last() =~= answers);
                    assert(kept(next) == match answer {
                        Some(row) => rows@.push(row),
                        None => rows@,
                    }) by { reveal(kept); }
                    answers = next;
                    assert(all.skip(at).drop_first() =~= all.skip(at + 1));
                }
                if let Some(row) = answer { rows.push(row); }
            }
        }
    }
}

/// The first answer that `judge` gives. No item behind it is judged. `None` says that it had an answer for none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        items.obeys_prophetic_iter_laws(),
        items.decrease() is Some,
        forall|item: I::Item| #[trigger] call_requires(judge, (item,)),
    ensures match out {
        Some(answer) => exists|at: int| {
            &&& 0 <= at < items.remaining().len()
            &&& #[trigger] silent(judge, items.remaining(), at)
            &&& call_ensures(judge, (items.remaining()[at],), Some(answer))
        },
        None => silent(judge, items.remaining(), items.remaining().len() as int),
    },
))]
pub fn find<R, I: Iterator, F: Fn(I::Item) -> Option<R>>(items: I, judge: F) -> Option<R> {
    let mut rest = items;
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = IteratorSpec::remaining(&rest);
        let ghost mut seen: int = 0;
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            all == items.remaining(),
            0 <= seen <= all.len(),
            silent(judge, all, seen),
            IteratorSpec::remaining(&rest) == all.skip(seen),
            IteratorSpec::obeys_prophetic_iter_laws(&rest),
            IteratorSpec::decrease(&rest) is Some,
            forall|item: I::Item| #[trigger] call_requires(judge, (item,)),
        decreases IteratorSpec::decrease(&rest)->Some_0,
    ))]
    loop {
        let Some(item) = rest.next() else { return None };
        #[cfg(verus_keep_ghost)]
        proof! { assert(item == all[seen]); }
        let told = judge(item);
        #[cfg(verus_keep_ghost)]
        proof! { assert(call_ensures(judge, (all[seen],), told)); }
        if told.is_some() { return told; }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(all.skip(seen).drop_first() =~= all.skip(seen + 1));
            seen = seen + 1;
        }
    }
}

/// What `step` answers where it is `due`. It does not run elsewhere.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires due ==> call_requires(step, ()),
    ensures
        due ==> (out matches Some(answer) && call_ensures(step, (), answer)),
        !due ==> out is None,
))]
pub fn run_where<R, F: FnOnce() -> R>(due: bool, step: F) -> Option<R> {
    if due { Some(step()) } else { None }
}

/// What `step` answers about what was `found`. It does not run where nothing was.
#[cfg_attr(not(verus_keep_ghost), allow(clippy::manual_map, reason = "The body has the two answers of its contract."))]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires found matches Some(it) ==> call_requires(step, (it,)),
    ensures
        found matches Some(it) ==> (out matches Some(answer) && call_ensures(step, (it,), answer)),
        found is None ==> out is None,
))]
pub fn run_on<T, R, F: FnOnce(T) -> R>(found: Option<T>, step: F) -> Option<R> {
    match found {
        Some(it) => Some(step(it)),
        None => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_step_sees_every_item_once_and_in_order() {
        let mut seen = Vec::new();
        visit(&mut seen, 0..5, |seen, item| seen.push(item));
        assert_eq!(seen, [0, 1, 2, 3, 4]);
    }

    #[test]
    fn a_walk_ends_at_the_first_refusal() {
        for refused in 0..5 {
            let mut seen = Vec::new();
            let out = each(&mut seen, 0..4, |seen, item| { seen.push(item); if item == refused { Err(item) } else { Ok(()) } });
            assert_eq!(out, if refused < 4 { Err(refused) } else { Ok(()) });
            assert_eq!(seen, (0..=refused.min(3)).collect::<Vec<_>>());
            let rows = sift(0..4, |item| if item == refused { Err(item) } else { Ok((item % 2 == 0).then_some(item)) });
            assert_eq!(rows, if refused < 4 { Err(refused) } else { Ok(vec![0, 2]) });
        }
    }

    #[test]
    fn the_first_answer_is_found() {
        assert_eq!(find(0..9, |item| (item % 4 == 3).then_some(item * 10)), Some(30));
        assert_eq!(find(0..3, |item| (item % 4 == 3).then_some(item)), None);
    }

    #[test]
    fn a_step_runs_exactly_where_it_is_due() {
        assert_eq!(run_where(true, || 7), Some(7));
        assert_eq!(run_where(false, || -> u8 { panic!("the step ran") }), None);
        assert_eq!(run_on(Some(3), |it| it + 1), Some(4));
        assert_eq!(run_on(None::<u8>, |_| -> u8 { panic!("the step ran") }), None);
    }
}
