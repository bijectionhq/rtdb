//! Scope and retention of a terminal hold, and what an unfinished receipt can prove.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Hold { Foreign, TooLong, Allowed }

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn admissible(same_database: bool, retain_for: u64, limit: u64) -> bool {
    same_database && retain_for <= limit
}

pub(super) open spec fn alone(repeated: Option<bool>) -> bool {
    repeated == Some(false)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Foreign <==> !same_database,
    out is TooLong <==> same_database && retain_for > limit,
    out is Allowed <==> admissible(same_database, retain_for, limit),
))]
pub(super) fn terminal_hold(same_database: bool, retain_for: u64, limit: u64) -> Hold {
    if !same_database { return Hold::Foreign; }
    if retain_for > limit { Hold::TooLong } else { Hold::Allowed }
}

/// Only a matching unfinished receipt reports whether another attempt was ordered.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 <==> repeated is Some,
    out.1 <==> alone(repeated),
))]
pub(super) fn refusal_witness(repeated: Option<bool>) -> (bool, bool) {
    match repeated {
        Some(again) => (true, !again),
        None => (false, false),
    }
}
