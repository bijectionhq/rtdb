//! Turn waits and the public wording of runtime failures.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == if panicked { "The task panicked"@ } else { "The task was cancelled"@ },
))]
pub(super) fn stop_message(panicked: bool) -> &'static str {
    if panicked { "The task panicked" } else { "The task was cancelled" }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    literal matches Some(text) ==> out == text,
    literal is None ==> out@ == "the text is withheld because it can quote data"@,
))]
pub(super) fn panic_text(literal: Option<&'static str>) -> &'static str {
    match literal {
        Some(text) => text,
        None => "the text is withheld because it can quote data",
    }
}

/// A wait interrupted by a turn starts a new timer only under the each-turn policy.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (waiting > 0 && (!first_only || !acquired)),
))]
// lean-link: act_watch = RTDB.System.ActWatch.timed
pub(super) fn timed_wait(first_only: bool, acquired: bool, waiting: u32) -> bool {
    waiting != 0 && !(first_only && acquired)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    name matches Some(text) ==> out == text,
    name is None ==> out@ == "unnamed"@,
))]
pub(super) fn thread_name(name: Option<&str>) -> &str {
    match name { Some(label) => label, None => "unnamed" }
}
