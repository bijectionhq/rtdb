//! Immediate retries and the effect of a terminal answer on carried pins.
//! Mounted by `verification/verus/w37_c09_steps`.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Delayed retries belong to the transport that owns the clock.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> *old(remaining) > 0 && immediate && (delay_ns is None || delay_ns == Some(0u128)),
    out ==> *final(remaining) + 1 == *old(remaining),
    !out ==> *final(remaining) == *old(remaining),
))]
pub(super) fn spend(remaining: &mut u32, immediate: bool, delay_ns: Option<u128>) -> bool {
    if *remaining == 0 || !immediate { return false; }
    if let Some(delay) = delay_ns {
        if delay > 0 { return false; }
    }
    *remaining -= 1;
    true
}

pub(super) enum Terminal {
    Applied,
    Validated,
    Refused,
    Excluded,
    NotApplied,
    Forgotten,
}

/// A forgotten outcome leaves both kinds of pin to witnessed expiry.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out == Some(true)) <==> terminal is Applied,
    (out is None) <==> terminal is Forgotten,
    (out == Some(false)) <==> (terminal is Validated || terminal is Refused || terminal is Excluded || terminal is NotApplied),
))]
pub(super) fn pin_effect(terminal: Terminal) -> Option<bool> {
    match terminal {
        Terminal::Applied => Some(true),
        Terminal::Validated | Terminal::Refused | Terminal::Excluded | Terminal::NotApplied => Some(false),
        Terminal::Forgotten => None,
    }
}
