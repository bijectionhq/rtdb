#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::iter::IteratorSpec};

/// Keep the entire input until its sole consumer finishes. The consumer may borrow
/// the record for validation and installation, but cannot substitute the returned group.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(apply, (&record,)),
    ensures
        out matches Ok((published, state)) ==> published == record
            && call_ensures(apply, (&record,), Ok(state)),
        out matches Err(error) ==> call_ensures(apply, (&record,), Err(error)),
))]
pub(super) fn publish<Record, State, Error>(
    record: Record,
    apply: impl FnOnce(&Record) -> Result<State, Error>,
) -> Result<(Record, State), Error> {
    let result = apply(&record);
    #[cfg(verus_keep_ghost)]
    proof! { assert(call_ensures(apply, (&record,), result)); };
    match result {
        Ok(state) => Ok((record, state)),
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
