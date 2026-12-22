//! What the combinators of an outcome keep. Every law calls the production function.

use crate::outcome::*;
use vstd::prelude::*;

verus! {

/// An effect that may have applied is read as unknown, whatever the error advises about a retry.
fn a_possible_effect_is_unknown(retry: Retry, prior_unknown: bool, interrupted: bool) {
    let fate = classify(OutcomeEffect::MayHaveApplied, retry, prior_unknown, interrupted);
    assert(fate is Unknown);
}

/// An unknown fate stays unknown through every combinator, and leaves the call in doubt.
fn an_unknown_fate_never_collapses<T, E>(recourse: Recourse, evidence: E, other: E, prior: Standing, audience: Audience, hidden: bool) {
    let outcome: Outcome<T, E> = Outcome::undecided(Fate::Unknown { recourse }, evidence);
    let standing = prior.after(&outcome);
    assert(standing is InDoubt);
    let next = |answer: T| -> (out: Outcome<T, E>) { Outcome::Decided(answer) };
    let bound = outcome.bind(next);
    assert(fate_of(bound) == Some(Fate::Unknown { recourse }));
    let private = |cause: &E| -> (out: bool) ensures out == hidden { hidden };
    let stand_in = |fate: Fate| -> (out: E) ensures out == other { other };
    let told = bound.redact_for_audience(audience, private, stand_in);
    assert(fate_of(told) == Some(Fate::Unknown { recourse }));
    let map = |cause: E| -> (out: (E, bool)) ensures out == (cause, true) { (cause, true) };
    let mapped = told.map_refusal(map);
    assert(fate_of(mapped) == Some(Fate::Unknown { recourse }));
}

/// A refusal ends the call. A send without the key is offered only after a send that did nothing.
fn a_refusal_is_never_sent_again<T, E>(fate: Fate, cause: E) {
    let outcome: Outcome<T, E> = Outcome::undecided(fate, cause);
    match outcome.retry_boundary() {
        Ok(_) => assert(false),
        Err((turn, _)) => {
            assert(fate is Refused ==> turn is Stop);
            assert(turn is Again ==> fate is Transient);
            assert(turn is SameKey ==> fate == (Fate::Unknown { recourse: Recourse::SameKey }));
        }
    }
}

/// Two private causes of one fate are told alike.
fn private_causes_are_told_alike<T, E>(fate: Fate, left: E, right: E, first: E, second: E)
    requires first == second,
{
    let left: Outcome<T, E> = Outcome::undecided(fate, left);
    let right: Outcome<T, E> = Outcome::undecided(fate, right);
    let private = |cause: &E| -> (out: bool) ensures out { true };
    let say_first = |fate: Fate| -> (out: E) ensures out == first { first };
    let say_second = |fate: Fate| -> (out: E) ensures out == second { second };
    let left = left.redact_for_audience(Audience::Client, private, say_first);
    let right = right.redact_for_audience(Audience::Client, private, say_second);
    assert(cause_of(left) == Some(first));
    assert(cause_of(left) == cause_of(right));
    assert(fate_of(left) == fate_of(right));
}

}
