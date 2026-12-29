//! Terminal answers, serving seats and the work handed back to a lifecycle caller.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub enum End { Unborn, Dropped, Sealed, Lost }
pub enum Refusal { Final, Lost }
pub enum Seat { Waking, Held, Parking, Released }
pub enum Call<T, S> { Answer(T), Seal(S) }

pub struct SealOrder<S, B> {
    pub seal: S,
    pub right: Option<B>,
}

pub struct SealPoint {
    pub version: u64,
    pub lsn: u64,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn definitive(end: End) -> bool {
    !(end is Lost)
}

pub open spec fn refused(end: End) -> Refusal {
    if definitive(end) { Refusal::Final } else { Refusal::Lost }
}

pub open spec fn serves(seat: Option<Seat>) -> bool {
    seat == Some(Seat::Held)
}

pub open spec fn authorized<S, B>(seal: S, right: Option<B>) -> SealOrder<S, B> {
    SealOrder { seal, right }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> definitive(end),
))]
pub(super) fn final_end(end: End) -> bool {
    match end {
        End::Lost => false,
        End::Unborn | End::Dropped | End::Sealed => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == refused(end),
))]
pub(super) fn refusal(end: End) -> Refusal {
    if final_end(end) { Refusal::Final } else { Refusal::Lost }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match end { None => Ok(()), Some(reason) => Err(refused(reason)) },
))]
pub(super) fn admission(end: Option<End>) -> Result<(), Refusal> {
    match end {
        None => Ok(()),
        Some(reason) => Err(refusal(reason)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (state is Held),
))]
pub(super) fn held(state: Seat) -> bool {
    match state {
        Seat::Held => true,
        Seat::Waking | Seat::Parking | Seat::Released => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> serves(seat),
))]
pub(super) fn serving(seat: Option<Seat>) -> bool {
    match seat {
        Some(state) => held(state),
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == authorized(seal, right),
))]
pub(super) fn seal_order<S, B>(seal: S, right: Option<B>) -> SealOrder<S, B> {
    SealOrder { right, seal }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match call {
        Call::Answer(value) => Call::Answer(value),
        Call::Seal(work) => Call::Seal(authorized(work, right)),
    },
))]
pub(super) fn for_caller<T, S, B>(call: Call<T, S>, right: Option<B>) -> Call<T, SealOrder<S, B>> {
    match call {
        Call::Answer(answer) => Call::Answer(answer),
        Call::Seal(seal) => Call::Seal(seal_order(seal, right)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.version == version, out.lsn == lsn,
))]
pub(super) fn seal_point(version: u64, lsn: u64) -> SealPoint {
    SealPoint { version, lsn }
}
