//! What the combinators of an outcome keep. Every law calls the production function.

use crate::{ending::*, outcome::*};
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

/// Once a writer may hold the write, no stop is told as a refusal, and the call is not sent again by itself.
fn a_stopped_write_is_never_told_as_not_applied(stop: Stop, write: WriteState, retry: Retry)
    requires write is MaybeHeld || write is Committed,
{
    let ending = ended(stop, write);
    assert(!(ending.effect is NotApplied));
    let fate = classify(ending.effect, retry, true, false);
    assert(fate is Unknown);
    let turn = fate.turn();
    assert(turn is Stop);
}

/// A call that wrote nothing is never told that it may have written.
fn a_stopped_read_is_never_told_as_applied(stop: Stop)
{
    let read = ended(stop, WriteState::Reads);
    assert(!(read.effect is MayHaveApplied));
    let unsent = ended(stop, WriteState::NotSent);
    assert(!(unsent.effect is MayHaveApplied));
}

/// The state of the write does not change the reason, and the reason does not change the effect.
fn the_reason_and_the_effect_do_not_mix(stop: Stop, other: Stop, write: WriteState, later: WriteState)
{
    let first = ended(stop, write);
    let second = ended(stop, later);
    assert(first.reason == second.reason);
    let third = ended(other, write);
    assert(first.effect == third.effect);
}

/// A call has no limit exactly when neither is set, and otherwise outlasts neither.
fn no_call_outlasts_a_limit(statement_ns: Option<u64>, call_ns: Option<u64>)
{
    match first_limit(statement_ns, call_ns) {
        None => assert(statement_ns is None && call_ns is None),
        Some(limit) => {
            assert(forall|end: u64| statement_ns == Some(end) || call_ns == Some(end) ==> limit.after_ns <= end);
            let ending = ended(limit.stop, WriteState::Reads);
            assert(ending.reason is StatementTimeout ==> statement_ns == Some(limit.after_ns));
            assert(ending.reason is DeadlineExceeded ==> call_ns == Some(limit.after_ns));
            assert(!(ending.reason is Cancelled));
        }
    }
}

}
