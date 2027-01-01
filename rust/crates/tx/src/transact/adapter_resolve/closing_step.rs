//! Publication lifetime at the grant time.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: erase_admission = RTDB.Writer.EraseAdmission.legLive
pub closed spec fn is_leg_live_spec(expiry: Option<i64>, grant: Option<i64>) -> bool {
    match expiry {
        None => true,
        Some(limit) => match grant {
            Some(tick) => tick < limit,
            None => false,
        },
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_leg_with_an_end_needs_a_known_moment_before_it() {
        assert!(is_leg_live(None, None) && is_leg_live(Some(5), Some(4)));
        assert!(!is_leg_live(Some(5), Some(5)) && !is_leg_live(Some(5), None));
    }
}
