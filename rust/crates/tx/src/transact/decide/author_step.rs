//! A staging decision carries the client's clearance or the engine's private witness.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Writer<C, E> {
    Client(C),
    Engine(E),
    /// A recorded refusal writes its receipt alone.
    Nobody,
}

#[allow(clippy::derivable_impls, reason = "The mounted proof needs the default writer's staging authority.")]
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<C, E> Default for Writer<C, E> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Nobody))]
    fn default() -> Self { Self::Nobody }
}

/// An untyped put is judged as a whole. A unit in any row takes precedence over a binary id.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum UntypedPut {
    Clear,
    Unit,
    BinaryId,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Clear <==> !unit && !binary,
    out is Unit <==> unit,
    out is BinaryId <==> !unit && binary,
))]
pub(super) fn untyped_put(unit: bool, binary: bool) -> UntypedPut {
    if unit { UntypedPut::Unit } else if binary { UntypedPut::BinaryId } else { UntypedPut::Clear }
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn witnessed<C, E>(writer: Writer<C, E>) -> bool {
    writer is Client || writer is Engine
}

pub open spec fn allowed(witness: bool, effects: usize) -> bool {
    witness || effects == 0
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Writer::<C, E>::Client(cleared),
))]
pub(crate) fn client<C, E>(cleared: C) -> Writer<C, E> {
    Writer::Client(cleared)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match *writer {
        Writer::Client(c) => out matches Some(token) && *token == c,
        Writer::Engine(_) | Writer::Nobody => out is None,
    },
))]
pub(crate) fn client_token<C, E>(writer: &Writer<C, E>) -> Option<&C> {
    match writer {
        Writer::Client(c) => Some(c),
        Writer::Engine(_) | Writer::Nobody => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match *writer {
        Writer::Engine(e) => out matches Some(token) && *token == e,
        Writer::Client(_) | Writer::Nobody => out is None,
    },
))]
pub(crate) fn engine_token<C, E>(writer: &Writer<C, E>) -> Option<&E> {
    match writer {
        Writer::Engine(e) => Some(e),
        Writer::Client(_) | Writer::Nobody => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == witnessed(*writer),
))]
pub(crate) fn authorized<C, E>(writer: &Writer<C, E>) -> bool {
    client_token(writer).is_some() || engine_token(writer).is_some()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if witnessed(*writer) { None } else { Some(0usize) },
))]
pub(crate) fn effect_limit<C, E>(writer: &Writer<C, E>) -> Option<usize> {
    if authorized(writer) { None } else { Some(0) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (limit is None || effects <= limit->Some_0),
))]
pub(crate) fn within_limit(limit: Option<usize>, effects: usize) -> bool {
    match limit { None => true, Some(maximum) => effects <= maximum }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == allowed(witnessed(*writer), effects),
))]
pub(crate) fn can_stage<C, E>(writer: &Writer<C, E>, effects: usize) -> bool {
    within_limit(effect_limit(writer), effects)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Ok <==> (witnessed(*writer) || effects@.len() == 0),
))]
pub(crate) fn stage<C, E, T>(writer: &Writer<C, E>, effects: &[T]) -> Result<(), ()> {
    if can_stage(writer, effects.len()) { Ok(()) } else { Err(()) }
}
