//! The numbers that an admission record takes at its birth and at each keeper round, and how a settling ends. They tell which
//! observations are over. That permits nothing by itself: only the fence of a segment ends the late writes to it.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use rtdb_store::register::Ruling;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::admission_floor_step::{HeldFloor, NextFloor, opening_floor, settling};

/// Every number of an admission record.
pub(super) struct Numbers {
    pub(super) generation: u64,
    pub(super) floor: u64,
    pub(super) closes_after_micros: Option<i64>,
}

/// How the exchange that settles a floor ended.
pub(super) enum Ending<R> {
    Stands(Option<R>),
    Exhausted,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn born(generation: u64, held: Option<u64>) -> Numbers {
    Numbers {
        generation,
        floor: match held { Some(floor) => floor, None => 0 },
        closes_after_micros: None,
    }
}

pub(super) open spec fn told<R>(ending: Ending<R>) -> Result<Option<R>, ()> {
    match ending {
        Ending::Stands(record) => Ok(record),
        Ending::Exhausted => Err(()),
    }
}
}

/// A new generation keeps the floor of the one before and starts its own wait.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == born(generation, held),
))]
pub(super) fn opening(generation: u64, held: Option<u64>) -> Numbers {
    let next = opening_floor(held);
    Numbers { generation, floor: next.floor, closes_after_micros: next.closes_after_micros }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.generation == held.generation, out.floor == held.floor,
        out.closes_after_micros == held.closes_after_micros,
))]
pub(super) fn held_floor(held: Numbers) -> HeldFloor {
    HeldFloor { generation: held.generation, floor: held.floor, closes_after_micros: held.closes_after_micros }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.generation == generation, out.floor == next.floor,
        out.closes_after_micros == next.closes_after_micros,
))]
pub(super) fn advanced(generation: u64, next: NextFloor) -> Numbers {
    Numbers { generation, floor: next.floor, closes_after_micros: next.closes_after_micros }
}

/// A round writes the record that it read, at the generation that it judged, and the floor either stays or reaches it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !(out is Refuse),
    out matches Ruling::Write((record, next)) ==> held matches Some((read, numbers))
        && record == read && numbers.generation == judged && next.generation == judged
        && (next.floor == numbers.floor || next.floor == judged),
))]
pub(super) fn round<T, R>(
    held: Option<(T, Numbers)>, judged: u64, lo_micros: i64, hi_micros: i64, term_micros: u32, behind_micros: u64,
) -> Ruling<(T, Numbers), R> {
    let floor = match held {
        Some((record, numbers)) => Some((record, held_floor(numbers))),
        None => None,
    };
    match settling(floor, judged, lo_micros, hi_micros, term_micros, behind_micros) {
        Ruling::Write((record, next)) => Ruling::Write((record, advanced(judged, next))),
        Ruling::Keep => Ruling::Keep,
        Ruling::Refuse(refusal) => Ruling::Refuse(refusal),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Ending::Stands(Some(record)),
))]
pub(super) fn written<R>(record: R) -> Ending<R> {
    Ending::Stands(Some(record))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Ending::Stands(current),
))]
pub(super) fn unchanged<R>(current: Option<R>) -> Ending<R> {
    Ending::Stands(current)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Ending::<R>::Exhausted,
))]
pub(super) fn exhausted<R>() -> Ending<R> {
    Ending::Exhausted
}

/// Spent attempts are an error of their own, never an absent record.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == told(ending),
))]
pub(super) fn settled<R>(ending: Ending<R>) -> Result<Option<R>, ()> {
    match ending {
        Ending::Stands(current) => Ok(current),
        Ending::Exhausted => Err(()),
    }
}
