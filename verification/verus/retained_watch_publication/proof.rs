#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/tx/src/transact/publication.rs"]
mod publication;

use publication::{applied_prefix, apply_effects, publish, receipt_position, refuses, settles};
use vstd::prelude::*;

verus! {

fn accepted_publication_keeps_the_receipt_and_full_effect_order() {
    let capture = |effects: &Vec<u64>| -> (out: Vec<u64>) ensures out@ == effects@ {
        let copied = effects.clone();
        assert(copied@ =~= effects@);
        copied
    };
    let apply = |receipt: &u64, effects: Vec<u64>| -> (out: Result<(), u8>)
        ensures out.is_ok() == (*receipt == 25 && effects@ == seq![3u64, 5u64, 8u64]),
                out matches Err(error) ==> error == 9,
    {
        if *receipt == 25 && effects.len() == 3 && effects[0] == 3 && effects[1] == 5 && effects[2] == 8 {
            assert(effects@ =~= seq![3u64, 5u64, 8u64]);
            Ok(())
        } else {
            Err(9)
        }
    };
    let applied = publish(25u64, vec![3u64, 5, 8], capture, apply);
    assert(applied matches Ok((group, ())) ==> group.receipt == 25 && group.effects@ == seq![3u64, 5u64, 8u64]);
    assert(applied.is_ok());
    let rejected = publish(26u64, vec![3u64, 5, 8], capture, apply);
    assert(rejected matches Err(error) && error == 9);
}

proof fn trace_step<State, Effect, Error, Apply: Fn(State, Effect) -> Result<State, Error>>(
    initial: State, effects: Seq<Effect>, apply: Apply, states: Seq<State>, index: int,
)
    requires applied_prefix(initial, effects, apply, states), 0 <= index < states.len() - 1,
    ensures apply.ensures((states[index], effects[index]), Ok(states[index + 1])),
{}

fn ordered_effects_replace_the_same_entry_in_order() {
    let update = |state: u8, effect: (u8, u8)| -> (out: Result<u8, ()>)
        ensures out == if state == effect.0 { Ok(effect.1) } else { Err(()) },
    {
        if state == effect.0 { Ok(effect.1) } else { Err(()) }
    };
    let effects = vec![(3u8, 8u8), (8, 5), (5, 12)];
    proof! { assert(effects@ =~= seq![(3u8, 8u8), (8u8, 5u8), (5u8, 12u8)]); }
    let observed = apply_effects(3u8, effects, update);
    proof! {
        match observed {
            Ok(value) => {
                let ghost states = choose|states: Seq<u8>|
                    applied_prefix(3u8, effects@, update, states)
                    && states.len() == effects@.len() + 1 && states.last() == value;
                assert(states.len() == 4);
                assert(states[0int] == 3);
                trace_step(3u8, effects@, update, states, 0);
                assert(states[1int] == 8);
                trace_step(3u8, effects@, update, states, 1);
                assert(states[2int] == 5);
                trace_step(3u8, effects@, update, states, 2);
                assert(value == 12);
            },
            Err(error) => {
                let ghost states = choose|states: Seq<u8>|
                    applied_prefix(3u8, effects@, update, states)
                    && states.len() <= effects@.len()
                    && update.ensures((states.last(), effects@[states.len() - 1]), Err(error));
                assert(1 <= states.len() <= 3);
                assert(states[0int] == 3);
                if states.len() > 1 {
                    trace_step(3u8, effects@, update, states, 0);
                    assert(states[1int] == 8);
                }
                if states.len() > 2 {
                    trace_step(3u8, effects@, update, states, 1);
                    assert(states[2int] == 5);
                }
                assert(states.last() == effects@[states.len() - 1].0);
                assert(false);
            },
        }
    }
}

fn terminal_binds_the_original_source_and_checks_the_cutoff() {
    let ordinary = receipt_position(7, false);
    let reserved = receipt_position(7, true);
    let exhausted = receipt_position(u64::MAX, true);
    let good = settles(7, 7, 8, 8, 11, Some(12));
    let wrong = settles(7, 6, 8, 8, 11, Some(12));
    let at_cutoff = settles(7, 7, 8, 8, 12, Some(12));
    let discharged = refuses(7, 7, 9);
    let before_source = refuses(7, 7, 6);
    assert(ordinary == Some(7) && reserved == Some(8) && exhausted.is_none());
    assert(good && !wrong && !at_cutoff && discharged && !before_source);
}

}
