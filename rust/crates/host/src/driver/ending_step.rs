//! Which failure a process that stops keeps, and what it says of its end.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How one component left the set of those that run.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ComponentEnd<E, P> {
    /// It ended as it may: it answered, or it was interrupted.
    Ended,
    Failed(E),
    /// Its task did not run to its end.
    Lost(P),
}

/// What a stopped process says of its end.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Ending<E, C> {
    Failed(E),
    /// Nothing failed, and the supervisor recorded why it stopped.
    Recorded(C),
    Unexplained,
}

/// `interrupted` says of an error that the stop itself caused it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match joined {
        Ok(Ok(_)) => ComponentEnd::<E, P>::Ended,
        Ok(Err(error)) => if interrupted { ComponentEnd::Ended } else { ComponentEnd::Failed(error) },
        Err(lost) => ComponentEnd::Lost(lost),
    },
))]
pub(crate) fn component_end<E, P>(joined: Result<Result<(), E>, P>, interrupted: bool) -> ComponentEnd<E, P> {
    match joined {
        Ok(Ok(())) => ComponentEnd::Ended,
        Ok(Err(error)) => if interrupted { ComponentEnd::Ended } else { ComponentEnd::Failed(error) },
        Err(lost) => ComponentEnd::Lost(lost),
    }
}

/// The failure that a component answered with. A lost task answered nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        end matches ComponentEnd::Failed(error) ==> out == Some(error),
        !(end is Failed) ==> out is None,
))]
pub(crate) fn failure_of<E, P>(end: ComponentEnd<E, P>) -> Option<E> {
    match end {
        ComponentEnd::Failed(error) => Some(error),
        ComponentEnd::Ended | ComponentEnd::Lost(_) => None,
    }
}

/// The first failure stands, whatever follows it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if held is Some { held } else { next }))]
pub(crate) fn first_failure<E>(held: Option<E>, next: Option<E>) -> Option<E> {
    match held {
        Some(first) => Some(first),
        None => next,
    }
}

/// A failure while the components stop makes any other end a failed one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        failure matches Some(error) ==> out == Ending::<E, C>::Failed(error),
        failure is None ==> match cause {
            Some(cause) => out == Ending::<E, C>::Recorded(cause),
            None => out is Unexplained,
        },
))]
pub(crate) fn ending<E, C>(failure: Option<E>, cause: Option<C>) -> Ending<E, C> {
    match (failure, cause) {
        (Some(error), _) => Ending::Failed(error),
        (None, Some(cause)) => Ending::Recorded(cause),
        (None, None) => Ending::Unexplained,
    }
}
