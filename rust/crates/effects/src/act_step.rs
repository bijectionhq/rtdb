//! What a look at the request to stop leaves behind, and what it answers.
//!
//! `verification/verus/w26_c10_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Whether an act counts as stopped short after a look. Only a look at a request says so, and nothing takes it back.
pub(super) open spec fn short_after(asked: bool, short: bool) -> bool {
    short || asked
}

}

/// Whether a look has to mark the act as stopped short. One that is marked already needs no second mark.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out ==> asked,
    (short || out) == short_after(asked, short),
    short ==> !out,
))]
pub(super) fn marks_short(asked: bool, short: bool) -> bool {
    asked && !short
}

/// Whether the act stops at this step. `asked` is absent where nobody watches the act, and such an act goes on.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> asked == Some(true)))]
pub(super) fn stops_here(asked: Option<bool>) -> bool {
    match asked {
        Some(asked) => asked,
        None => false,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_the_first_look_at_a_request_marks_the_act() {
        assert!(marks_short(true, false));
        assert!(!marks_short(true, true) && !marks_short(false, false) && !marks_short(false, true));
        assert!(stops_here(Some(true)) && !stops_here(Some(false)) && !stops_here(None));
    }
}
