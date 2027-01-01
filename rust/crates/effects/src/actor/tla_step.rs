//! TLA string spelling, reachable state numbering and exclusive input selection.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn available(count: usize, limit: usize) -> bool {
    limit > count
}

pub open spec fn admitted(count: usize, limit: usize) -> bool {
    count <= limit
}

pub open spec fn letter(byte: u8) -> bool {
    65 <= byte <= 90 || 97 <= byte <= 122
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == letter(byte),
))]
pub(crate) fn ascii_letter(byte: u8) -> bool {
    (65 <= byte && byte <= 90) || (97 <= byte && byte <= 122)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> 48 <= byte <= 57,
))]
pub(crate) fn ascii_digit(byte: u8) -> bool {
    48 <= byte && byte <= 57
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (letter(byte) || 48 <= byte <= 57 || byte == 95),
))]
pub(crate) fn label_byte(byte: u8) -> bool {
    ascii_letter(byte) || ascii_digit(byte) || byte == 95
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == admitted(reached, limit),
))]
pub(crate) fn within_limit(reached: usize, limit: usize) -> bool {
    reached <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == available(count, limit),
))]
pub(crate) fn room_for_state(count: usize, limit: usize) -> bool {
    count < limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count < usize::MAX,
    ensures out == count + 1,
))]
pub(crate) fn next_number(count: usize) -> usize {
    count + 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> rank is Some,
))]
pub(crate) fn hears(rank: Option<u8>) -> bool {
    match rank { Some(_) => true, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> acts > 0,
))]
pub(crate) fn takes_answers(acts: usize) -> bool {
    acts != 0
}

use super::super::exclusive::Posture;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match posture {
    Posture::Resting => out == (None::<A>, false),
    Posture::Acting(act) => out == (Some(act), false),
    Posture::Ended => out == (None::<A>, true),
}))]
pub(super) fn exclusive_act<A>(posture: Posture<A>) -> (Option<A>, bool) {
    match posture {
        Posture::Resting => (None, false),
        Posture::Acting(act) => (Some(act), false),
        Posture::Ended => (None, true),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@ == if ended { "TRUE"@ } else { "FALSE"@ },
))]
pub(super) fn ended_literal(ended: bool) -> &'static str {
    if ended { "TRUE" } else { "FALSE" }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if fresh { Some(state) } else { None },
))]
pub(super) fn newly_reached<C>(fresh: bool, state: C) -> Option<C> {
    if fresh { Some(state) } else { None }
}
