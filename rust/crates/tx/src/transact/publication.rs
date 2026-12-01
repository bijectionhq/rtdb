#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::iter::IteratorSpec};

pub struct Publication<R, E> {
    pub receipt: R,
    pub effects: E,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires observe.requires((&effects,)), apply.requires((&receipt, effects)),
    ensures
        out matches Ok((publication, state)) ==> publication.receipt == receipt
            && observe.ensures((&effects,), publication.effects)
            && apply.ensures((&receipt, effects), Ok(state)),
        out matches Err(error) ==> apply.ensures((&receipt, effects), Err(error)),
))]
pub(super) fn publish<R, E, Observed, State, Error>(
    receipt: R,
    effects: Vec<E>,
    observe: impl FnOnce(&Vec<E>) -> Observed,
    apply: impl FnOnce(&R, Vec<E>) -> Result<State, Error>,
) -> Result<(Publication<R, Observed>, State), Error> {
    let observed = observe(&effects);
    #[cfg(verus_keep_ghost)]
    proof! { assert(observe.ensures((&effects,), observed)); };
    let result = apply(&receipt, effects);
    #[cfg(verus_keep_ghost)]
    proof! { assert(apply.ensures((&receipt, effects), result)); };
    match result {
        Ok(state) => Ok((Publication { receipt, effects: observed }, state)),
        Err(error) => Err(error),
    }
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn applied_prefix<State, Effect, Error, Apply: Fn(State, Effect) -> Result<State, Error>>(
        initial: State, effects: Seq<Effect>, apply: Apply, states: Seq<State>,
    ) -> bool {
        &&& 1 <= states.len() <= effects.len() + 1
        &&& states.first() == initial
        &&& forall|i: int| 0 <= i < states.len() - 1 ==>
            #[trigger] apply.ensures((states[i], effects[i]), Ok(states[i + 1]))
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|state: State, effect: Effect| #[trigger] apply.requires((state, effect)),
    ensures
        out matches Ok(state) ==> exists|states: Seq<State>|
            #[trigger] applied_prefix(initial, effects@, apply, states)
                && states.len() == effects@.len() + 1 && states.last() == state,
        out matches Err(error) ==> exists|states: Seq<State>|
            #[trigger] applied_prefix(initial, effects@, apply, states)
                && states.len() <= effects@.len()
                && apply.ensures((states.last(), effects@[states.len() - 1]), Err(error)),
))]
pub(super) fn apply_effects<State, Effect, Error>(
    initial: State,
    effects: Vec<Effect>,
    apply: impl Fn(State, Effect) -> Result<State, Error>,
) -> Result<State, Error> {
    let mut pending = effects.into_iter();
    let mut state = initial;
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost ordered = IteratorSpec::remaining(&pending);
        let ghost mut states = seq![initial];
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(invariant
        ordered == effects@,
        applied_prefix(initial, ordered, apply, states),
        states.last() == state,
        IteratorSpec::remaining(&pending) == ordered.skip(states.len() - 1),
        IteratorSpec::obeys_prophetic_iter_laws(&pending),
        IteratorSpec::decrease(&pending) is Some,
        forall|state: State, effect: Effect| #[trigger] apply.requires((state, effect)),
        decreases IteratorSpec::decrease(&pending)->Some_0,
    ))]
    loop {
        let Some(effect) = pending.next() else {
            #[cfg(verus_keep_ghost)]
            proof! { assert(states.len() == ordered.len() + 1); };
            return Ok(state);
        };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost index = states.len() - 1; }
        #[cfg(verus_keep_ghost)]
        proof! { assert(effect == ordered[index]); };
        match apply(state, effect) {
            Ok(next) => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(apply.ensures((state, effect), Ok(next)));
                    states = states.push(next);
                    assert(applied_prefix(initial, ordered, apply, states));
                };
                state = next;
            }
            Err(error) => {
                #[cfg(verus_keep_ghost)]
                proof! { assert(apply.ensures((states.last(), ordered[index]), Err(error))); };
                return Err(error);
            }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if timed {
        if original < u64::MAX { Some((original as int + 1) as u64) } else { None }
    } else {
        Some(original)
    },
))]
pub(super) fn receipt_position(original: u64, timed: bool) -> Option<u64> {
    if timed { original.checked_add(1) } else { Some(original) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (pending == source && position == receipt_position
        && (cutoff matches Some(upper) && system_time < upper)),
))]
pub(super) fn settles(
    pending: u64,
    source: u64,
    position: u64,
    receipt_position: u64,
    system_time: i64,
    cutoff: Option<i64>,
) -> bool {
    pending == source && position == receipt_position && matches!(cutoff, Some(upper) if system_time < upper)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (pending == source && source < position)))]
pub(super) fn refuses(pending: u64, source: u64, position: u64) -> bool {
    pending == source && source < position
}
