//! Only an error from a step that ran out of time reaches the protocol's error translator.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Settlement<T, E> {
    Keep(Result<T, E>),
    Retell(E),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match result {
        Ok(value) => out == Settlement::Keep(Ok(value)),
        Err(error) => if elapsed {
            out == Settlement::Retell(error)
        } else {
            out == Settlement::Keep(Err(error))
        },
    },
))]
pub(super) fn settle<T, E>(result: Result<T, E>, elapsed: bool) -> Settlement<T, E> {
    match result {
        Err(error) if elapsed => Settlement::Retell(error),
        Err(error) => Settlement::Keep(Err(error)),
        Ok(value) => Settlement::Keep(Ok(value)),
    }
}

/// A step may start only while the statement has time left.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> !lapsed,
    out is Err <==> lapsed,
))]
pub(super) fn check_deadline(lapsed: bool) -> Result<(), ()> {
    if lapsed { Err(()) } else { Ok(()) }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum DeadlineAction<T> {
    Unbounded,
    Race(T),
    Cancel,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match deadline {
        None => out is Unbounded,
        Some((end, expired)) => if expired {
            out is Cancel
        } else {
            out == DeadlineAction::Race(end)
        },
    },
))]
pub(super) fn deadline_action<T>(deadline: Option<(T, bool)>) -> DeadlineAction<T> {
    match deadline {
        None => DeadlineAction::Unbounded,
        Some((_, true)) => DeadlineAction::Cancel,
        Some((end, false)) => DeadlineAction::Race(end),
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum StepEnd<T> {
    Finished(T),
    AfterCancellation(T),
}

/// Preserve the step's own result even when the deadline won the race.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match end {
        StepEnd::Finished(value) => out == (value, false),
        StepEnd::AfterCancellation(value) => out == (value, true),
    },
))]
pub(super) fn reported_end<T>(end: StepEnd<T>) -> (T, bool) {
    match end {
        StepEnd::Finished(value) => (value, false),
        StepEnd::AfterCancellation(value) => (value, true),
    }
}

/// Preserve the complete error unless the deadline owns its cancellation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    timeout ==> out is None,
    !timeout ==> out == Some(error),
))]
pub(super) fn original_error<E>(error: E, timeout: bool) -> Option<E> {
    if timeout { None } else { Some(error) }
}

/// The protocol sees the original result unless cancellation preceded an error.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match end {
        StepEnd::Finished(result) => out == Settlement::Keep(result),
        StepEnd::AfterCancellation(Ok(value)) => out == Settlement::Keep(Ok(value)),
        StepEnd::AfterCancellation(Err(error)) => out == Settlement::Retell(error),
    },
))]
pub(super) fn settle_step<T, E>(end: StepEnd<Result<T, E>>) -> Settlement<T, E> {
    let (result, elapsed) = reported_end(end);
    settle(result, elapsed)
}

/// The translator receives only an error returned after deadline cancellation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires end matches StepEnd::AfterCancellation(Err(error)) ==> call_requires(retell, (error,)),
    ensures match end {
        StepEnd::Finished(result) => out == result,
        StepEnd::AfterCancellation(Ok(value)) => out == Ok(value),
        StepEnd::AfterCancellation(Err(error)) =>
            out matches Err(translated) && call_ensures(retell, (error,), translated),
    },
))]
pub(super) fn translated_end<T, E, F: FnOnce(E) -> E>(end: StepEnd<Result<T, E>>, retell: F) -> Result<T, E> {
    match settle_step(end) {
        Settlement::Keep(result) => result,
        Settlement::Retell(error) => Err(retell(error)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires lapsed ==> call_requires(timeout, ()),
    ensures
        out is Ok <==> !lapsed,
        out matches Err(reason) ==> call_ensures(timeout, (), reason),
))]
pub(super) fn deadline_result<E, F: FnOnce() -> E>(lapsed: bool, timeout: F) -> Result<(), E> {
    match check_deadline(lapsed) {
        Ok(()) => Ok(()),
        Err(()) => Err(timeout()),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires elapsed ==> call_requires(timeout, ()),
    ensures
        !elapsed ==> out == error,
        elapsed ==> call_ensures(timeout, (), out),
))]
pub(super) fn retold_error<E, F: FnOnce() -> E>(error: E, elapsed: bool, timeout: F) -> E {
    match original_error(error, elapsed) {
        Some(original) => original,
        None => timeout(),
    }
}

/// An unbounded step needs no clock sample. Only a live deadline enters the race.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires end is Some ==> call_requires(lapsed, ()),
    ensures match end {
        None => out is Unbounded,
        Some(at) => (out is Cancel && call_ensures(lapsed, (), true))
            || (out == DeadlineAction::Race(at) && call_ensures(lapsed, (), false)),
    },
))]
pub(super) fn start_action<T, F: FnOnce() -> bool>(end: Option<T>, lapsed: F) -> DeadlineAction<T> {
    let deadline = match end {
        None => None,
        Some(at) => Some((at, lapsed())),
    };
    deadline_action(deadline)
}

/// Only a completed step may bypass cancellation and settlement.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match completed {
        Some(value) => out == Some(StepEnd::Finished(value)),
        None => out is None,
    },
))]
pub(super) fn race_end<T>(completed: Option<T>) -> Option<StepEnd<T>> {
    match completed {
        Some(done) => Some(StepEnd::Finished(done)),
        None => None,
    }
}

/// Cancellation changes the elapsed flag without replacing the step's own result.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == StepEnd::AfterCancellation(value)))]
pub(super) fn cancelled_end<T>(value: T) -> StepEnd<T> {
    StepEnd::AfterCancellation(value)
}

/// Never replace a cancellation that leaves the outcome of an earlier write unknown.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        call_requires(prior_unknown, (&error,)),
        call_requires(is_cancelled, (&error,)),
        call_ensures(prior_unknown, (&error,), false) && call_ensures(is_cancelled, (&error,), true)
            ==> call_requires(timeout, ()),
    ensures
        (out == error && (call_ensures(prior_unknown, (&error,), true) || call_ensures(is_cancelled, (&error,), false)))
        || (call_ensures(prior_unknown, (&error,), false) && call_ensures(is_cancelled, (&error,), true)
            && call_ensures(timeout, (), out)),
))]
pub(super) fn statement_error<E, U, C, F>(error: E, prior_unknown: U, is_cancelled: C, timeout: F) -> E
where
    U: FnOnce(&E) -> bool,
    C: FnOnce(&E) -> bool,
    F: FnOnce() -> E,
{
    let unknown = prior_unknown(&error);
    let cancelled = is_cancelled(&error);
    let elapsed = super::timeout::report_timeout(unknown, cancelled);
    retold_error(error, elapsed, timeout)
}

/// Give the shell the work to cancel only when the step has no result yet.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match completed {
        Some(done) => out == Ok(StepEnd::Finished(done)),
        None => out == Err(work),
    },
))]
pub(super) fn race_outcome<T, W>(completed: Option<T>, work: W) -> Result<StepEnd<T>, W> {
    match race_end(completed) {
        Some(finished) => Ok(finished),
        None => Err(work),
    }
}

/// Return completed work directly, otherwise cancel before the shell awaits settlement.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires completed is None ==> call_requires(cancel, (work,)),
    ensures match completed {
        Some(value) => out == Some(StepEnd::Finished(value)),
        None => out is None && call_ensures(cancel, (work,), ()),
    },
))]
pub(super) fn cancel_pending<T, W, F: FnOnce(W)>(completed: Option<T>, work: W, cancel: F) -> Option<StepEnd<T>> {
    match race_outcome(completed, work) {
        Ok(end) => Some(end),
        Err(pending) => {
            cancel(pending);
            None
        }
    }
}
