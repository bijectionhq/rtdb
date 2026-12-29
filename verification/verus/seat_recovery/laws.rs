use crate::attempt_error::AttemptError;
use crate::failure::{AttemptFailureKind, LocalResetContext, RefusalKind};
use crate::outcome::{Retry, classify};
use crate::recovery_step::{hears, serves_at_prefix};
use vstd::prelude::*;

verus! {

fn an_unresolved_attempt_is_never_reclassified<A, S>(error: AttemptError<A, S>) {
    let ghost had_diagnostic = error.cause().1 is Some;
    let uncertain = error.unresolved();
    let diagnostic = uncertain.log_refusal_step();
    assert(uncertain is Unresolved || uncertain is MayHold);
    assert(diagnostic is Some <==> had_diagnostic);
}

fn a_batch_the_log_may_hold_is_never_told_as_refused(kind: AttemptFailureKind, retry: Retry) {
    let effect = kind.write_state().effect();
    let fate = classify(effect, retry, false, false);
    assert(kind.may_hold() ==> fate is Unknown);
    assert(!kind.may_hold() ==> effect is NotApplied);
}

fn pressure_preserves_the_write_effect(kind: AttemptFailureKind, ctx: LocalResetContext) {
    let result = kind.disposition(RefusalKind::LogPressure, ctx);
    let effect = result.write.effect();
    let definite = kind.is_definite();
    assert(result.note_flush_pressure);
    assert(definite <==> effect is NotApplied);
    assert(!definite ==> result.kind is Recover);
}

fn local_reset_requires_the_acknowledged_prefix(
    kind: AttemptFailureKind, refusal: RefusalKind, acknowledged: u64, head: u64, epoch: u64, prefix_epoch: u64,
    closed: bool, in_doubt: bool,
) {
    let serving_at_prefix = serves_at_prefix(acknowledged, head, epoch, prefix_epoch);
    let ctx = LocalResetContext { has_prefix: true, has_seat: true, closed, in_doubt, serving_at_prefix };
    let decision = kind.disposition(refusal, ctx);
    assert(decision.kind is LocalReset <==> kind is Unsent && !closed && !in_doubt
        && acknowledged == head && epoch >= prefix_epoch);
}

fn reset_eligibility_reaches_the_writer(kind: AttemptFailureKind, refusal: RefusalKind, ctx: LocalResetContext) {
    let eligible = kind.resets_locally(ctx);
    let result = kind.disposition(refusal, ctx);
    assert(result.kind is LocalReset <==> eligible);
    assert((!ctx.has_prefix || !ctx.has_seat) ==> result.kind is Recover);
}

fn recovery_failure_takes_priority(space: bool) {
    let answer = hears(true, space);
    assert(answer is Recovery);
}

}
