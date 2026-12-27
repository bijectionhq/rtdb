//! Publication lifetime and the start of the erase deadline.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: erase_admission = RTDB.Writer.EraseAdmission.legLive
pub open spec fn is_leg_live_spec(expiry: Option<i64>, grant: Option<i64>) -> bool {
    match expiry {
        None => true,
        Some(limit) => match grant {
            Some(tick) => tick < limit,
            None => false,
        },
    }
}

// lean-link: erase_admission = RTDB.Writer.EraseAdmission.origin
pub open spec fn runs_from_spec(request: Option<i64>, commit: i64) -> i64 {
    match request {
        Some(start) => if commit < start { commit } else { start },
        None => commit,
    }
}

} // verus!

/// Whether the staged legs of a publication are live at `moment`, the time of its grant. A leg with an end needs the time to be
/// known.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == is_leg_live_spec(live_until, moment),
        out && live_until is Some ==> moment is Some && moment->0 < live_until->0,
        !out ==> live_until is Some && (moment matches Some(at) ==> live_until->0 <= at),
))]
pub fn is_leg_live(live_until: Option<i64>, moment: Option<i64>) -> bool {
    match (live_until, moment) {
        (None, _) => true,
        (Some(end), Some(at)) => at < end,
        (Some(_), None) => false,
    }
}

/// When the legal deadline of an erase starts to run: when it was asked for, and at its commit at the latest.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == runs_from_spec(requested, commit),
        out <= commit,
        requested matches Some(asked) ==> out <= asked,
        out == commit || requested == Some(out),
))]
pub fn runs_from(requested: Option<i64>, commit: i64) -> i64 {
    match requested {
        Some(asked) => if asked < commit { asked } else { commit },
        None => commit,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_leg_with_an_end_needs_a_known_moment_before_it() {
        assert!(is_leg_live(None, None) && is_leg_live(Some(5), Some(4)));
        assert!(!is_leg_live(Some(5), Some(5)) && !is_leg_live(Some(5), None));
    }

    #[test]
    fn a_deadline_runs_from_the_request_and_never_from_after_the_commit() {
        assert_eq!((runs_from(None, 9), runs_from(Some(4), 9), runs_from(Some(12), 9)), (9, 4, 9));
    }
}
