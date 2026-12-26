//! Route replies, adjacent intent batches and the drain retry budget.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub(crate) enum Reply { Settled, Retired(u64), Draining }

pub(crate) enum RequestKind { Intent, Retire, BeginDrain }

pub(crate) enum Drain<T> { Done(T), Retry(usize), Conflict }

pub(crate) enum Acquisition<T> { Moved, Vacant, Held(T), Fence(T) }

/// A former owner cannot acquire even an empty journal.
/// Only the owner already named by the observed bounds can skip the exchange.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if !owns { Acquisition::Moved } else {
        match observed {
            None => Acquisition::Vacant,
            Some(pair) => if pair.0 == Some(instance) { Acquisition::Held(pair.1) } else { Acquisition::Fence(pair.1) },
        }
    },
))]
pub(crate) fn acquisition<T>(owns: bool, instance: u128, observed: Option<(Option<u128>, T)>) -> Acquisition<T> {
    if !owns { return Acquisition::Moved; }
    match observed {
        None => Acquisition::Vacant,
        Some((Some(held), bounds)) if held == instance => Acquisition::Held(bounds),
        Some((_, bounds)) => Acquisition::Fence(bounds),
    }
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn can_retry(left: usize) -> bool {
    left > 0
}

pub(crate) open spec fn take_next(left: usize) -> Option<usize> {
    if can_retry(left) { Some((left - 1) as usize) } else { None }
}

pub(crate) open spec fn retired(reply: Reply) -> Option<u64> {
    match reply {
        Reply::Retired(position) => Some(position),
        Reply::Settled | Reply::Draining => None,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> reply is Settled,
))]
pub(crate) fn settled(reply: Reply) -> bool {
    match reply {
        Reply::Settled => true,
        Reply::Retired(_) | Reply::Draining => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == retired(reply),
))]
pub(crate) fn retirement(reply: Reply) -> Option<u64> {
    match reply {
        Reply::Settled | Reply::Draining => None,
        Reply::Retired(at) => Some(at),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> kind is Intent,
))]
pub(crate) fn joins_batch(kind: RequestKind) -> bool {
    match kind {
        RequestKind::Intent => true,
        RequestKind::Retire | RequestKind::BeginDrain => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0@ == Seq::<I>::empty().push(intent), out.1@ == Seq::<A>::empty().push(answer),
))]
pub(crate) fn first_intent<I, A>(intent: I, answer: A) -> (Vec<I>, Vec<A>) {
    let mut intents = Vec::new();
    let mut answers = Vec::new();
    intents.push(intent);
    answers.push(answer);
    (intents, answers)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires batch.0@.len() == batch.1@.len(),
    ensures out.0@ == batch.0@.push(intent), out.1@ == batch.1@.push(answer),
        out.0@.len() == out.1@.len(),
))]
pub(crate) fn append_intent<I, A>(batch: (Vec<I>, Vec<A>), intent: I, answer: A) -> (Vec<I>, Vec<A>) {
    let mut batch = batch;
    batch.0.push(intent);
    batch.1.push(answer);
    batch
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match result { Ok(()) => Ok(success), Err(error) => Err(error) },
))]
pub(crate) fn commit_reply<T, E>(result: Result<(), E>, success: T) -> Result<T, E> {
    match result {
        Ok(()) => Ok(success),
        Err(error) => Err(error),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == take_next(left), (out is Some) <==> can_retry(left),
        out matches Some(rest) ==> rest + 1 == left,
))]
pub(crate) fn take_attempt(left: usize) -> Option<usize> {
    if left == 0 { None } else { Some(left - 1) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match reply {
        Some(value) => Drain::Done(value),
        None => match take_next(left) { Some(rest) => Drain::Retry(rest), None => Drain::Conflict },
    },
))]
pub(crate) fn drain_outcome<T>(reply: Option<T>, left: usize) -> Drain<T> {
    match reply {
        Some(value) => Drain::Done(value),
        None => match take_attempt(left) {
            Some(rest) => Drain::Retry(rest),
            None => Drain::Conflict,
        },
    }
}
