//! What an observation of the admission record allows this build, and for how long.
//!
//! `verification/verus/w24_c09_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the newest observation says of a write.
pub(super) enum Judgment {
    /// There is none, or it is too old.
    Unobserved,
    Admitted,
    Fenced,
}

#[cfg(verus_keep_ghost)]
verus! {
/// A cell without a record admits every build.
pub(super) open spec fn admits(listed: Option<bool>) -> bool { listed != Some(false) }

/// What is left of the term that starts at `lower` for a round whose latest possible instant is `upper`.
pub(super) open spec fn left(lower: int, upper: int, term: int) -> int {
    if lower + term <= upper { 0 } else { lower + term - upper }
}

/// An observation is over once it is as old as it may live.
pub(super) open spec fn live(age: u64, life: u64) -> bool { age < life }

/// An observation is whether the build was admitted, the most true time that passed since it began, and its life.
pub(super) open spec fn verdict(observed: Option<(bool, u64, u64)>) -> Judgment {
    match observed {
        Some((admitted, age, life)) => if !live(age, life) { Judgment::Unobserved }
            else if admitted { Judgment::Admitted }
            else { Judgment::Fenced },
        None => Judgment::Unobserved,
    }
}

/// While an observation lives, the keepers' time is before the end of the term that its round's lower bound started.
pub(super) proof fn a_live_observation_is_within_its_term(lower: int, upper: int, term: int, passed: int, age: u64, life: u64)
    requires
        life as int <= left(lower, upper, term),
        passed <= age,
        live(age, life),
    ensures upper + passed < lower + term,
{
}
}

/// The generation that an observation saw: 0 where the cell has no record.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    recorded is None ==> out == 0,
    recorded matches Some(generation) ==> out == generation,
))]
pub(super) fn generation_of(recorded: Option<u64>) -> u64 {
    match recorded {
        Some(generation) => generation,
        None => 0,
    }
}

/// Whether the build may write, by whether the record lists it, if there is a record.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> admits(listed)))]
pub(super) fn is_admitted(listed: Option<bool>) -> bool {
    match listed {
        Some(listed) => listed,
        None => true,
    }
}

/// How long an observation serves checks, counted from before its keeper round, which answered `[lower, upper]`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int <= left(lower as int, upper as int, term as int),
    left(lower as int, upper as int, term as int) <= u64::MAX ==> out as int == left(lower as int, upper as int, term as int),
))]
pub(super) fn lives_us(lower: i64, upper: i64, term: i64) -> u64 {
    let left = lower as i128 + term as i128 - upper as i128;
    if left <= 0 {
        0
    } else if left > u64::MAX as i128 {
        u64::MAX
    } else {
        left as u64
    }
}

/// A reading of the clock in whole microseconds, rounded up.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(micros) ==> nanos <= micros as int * 1_000,
))]
pub(super) fn counted_us(nanos: u128) -> Option<u64> {
    let micros = nanos / 1_000;
    if micros < u64::MAX as u128 { Some(micros as u64 + 1) } else { None }
}

/// Whether those who wait on the admission are told: only when it changed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held != admitted))]
pub(super) fn turns(held: bool, admitted: bool) -> bool {
    held != admitted
}

/// Whether an observation of this age still serves checks.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> live(age, life)))]
pub(super) fn is_live(age: u64, life: u64) -> bool {
    age < life
}

/// What the newest observation, its admission, its age and its life, says of a write.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == verdict(observed)))]
pub(super) fn judged(observed: Option<(bool, u64, u64)>) -> Judgment {
    match observed {
        Some((admitted, age, life)) => {
            if !is_live(age, life) {
                Judgment::Unobserved
            } else if admitted {
                Judgment::Admitted
            } else {
                Judgment::Fenced
            }
        }
        None => Judgment::Unobserved,
    }
}
