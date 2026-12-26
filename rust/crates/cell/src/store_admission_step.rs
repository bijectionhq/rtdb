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
/// The nearest number of 64 bits.
pub(super) open spec fn clamped(number: int) -> int {
    if number > i64::MAX { i64::MAX as int } else if number < i64::MIN { i64::MIN as int } else { number }
}

/// A cell without a record admits every build.
pub(super) open spec fn admits(listed: Option<bool>) -> bool { listed != Some(false) }

/// The keeper instant up to which an append made under an observation may be accepted.
pub(super) open spec fn ceiling(admitted: bool, lower: i64, term: i64) -> int {
    if admitted { clamped(lower + term) } else { i64::MIN as int }
}

/// An observation is over once it is as old as it may live.
pub(super) open spec fn live(age: u128, life: u128) -> bool { age < life }

/// An observation is whether the build was admitted, and its age.
pub(super) open spec fn verdict(observed: Option<(bool, u128)>, life: u128) -> Judgment {
    match observed {
        Some((admitted, age)) => if !live(age, life) { Judgment::Unobserved }
            else if admitted { Judgment::Admitted }
            else { Judgment::Fenced },
        None => Judgment::Unobserved,
    }
}

/// No instant is allowed before the first observation.
pub(super) open spec fn allowed_until(observed: Option<i64>) -> i64 {
    match observed { Some(ceiling) => ceiling, None => i64::MIN }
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

/// The ceiling of an observation whose keeper round began no earlier than `lower`. One that excludes this build lends no
/// time to a check that an earlier one passed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == ceiling(admitted, lower, term)))]
pub(super) fn append_ceiling(admitted: bool, lower: i64, term: i64) -> i64 {
    if !admitted {
        i64::MIN
    } else if term >= 0 && lower > i64::MAX - term {
        i64::MAX
    } else if term < 0 && lower < i64::MIN - term {
        i64::MIN
    } else {
        lower + term
    }
}

/// Whether those who wait on the admission are told: only when it changed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held != admitted))]
pub(super) fn turns(held: bool, admitted: bool) -> bool {
    held != admitted
}

/// Whether an observation of this age still serves checks.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> live(age, life)))]
pub(super) fn is_live(age: u128, life: u128) -> bool {
    age < life
}

/// What the newest observation, its admission and its age, says of a write.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == verdict(observed, life)))]
pub(super) fn judged(observed: Option<(bool, u128)>, life: u128) -> Judgment {
    match observed {
        Some((admitted, age)) => {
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

/// The ceiling of the newest observation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == allowed_until(observed)))]
pub(super) fn newest_ceiling(observed: Option<i64>) -> i64 {
    match observed {
        Some(ceiling) => ceiling,
        None => i64::MIN,
    }
}
