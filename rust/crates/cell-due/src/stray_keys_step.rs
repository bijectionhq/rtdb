//! When a stray key is told of, and when the keys that were told are forgotten.
//!
//! `verification/verus/w28_c11_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a reader does with a key that names no database.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Telling {
    /// An operator was told of the key.
    Repeated,
    /// The key is told, and kept beside the others.
    Beside,
    /// The key is told, and kept alone: there was no room beside the others.
    Alone,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn told(known: bool, held: int, limit: int) -> Telling {
    if known { Telling::Repeated } else if held < limit { Telling::Beside } else { Telling::Alone }
}

/// How many keys are kept after a key was handled.
pub(crate) open spec fn kept(telling: Telling, held: int) -> int {
    match telling {
        Telling::Repeated => held,
        Telling::Beside => held + 1,
        Telling::Alone => 1,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> held < limit,
))]
fn has_room(held: usize, limit: usize) -> bool {
    held < limit
}

/// What to do with a key while `held` keys are kept.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == told(known, held as int, limit as int),
))]
pub(crate) fn telling(known: bool, held: usize, limit: usize) -> Telling {
    if known {
        Telling::Repeated
    } else if has_room(held, limit) {
        Telling::Beside
    } else {
        Telling::Alone
    }
}

/// Whether the kept keys are forgotten first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> telling is Alone,
))]
pub(crate) fn forgets(telling: Telling) -> bool {
    match telling {
        Telling::Alone => true,
        Telling::Repeated | Telling::Beside => false,
    }
}

/// Whether an operator hears of the key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(telling is Repeated),
))]
pub(crate) fn tells(telling: Telling) -> bool {
    match telling {
        Telling::Repeated => false,
        Telling::Beside | Telling::Alone => true,
    }
}
