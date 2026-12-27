//! Which cuts, times and proofs a terminal reply to a Submit may carry.
//!
//! `verification/verus/w40_c05_steps` mounts this file and `rust/crates/adapter-api` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The time is known, and lies below the floor of the window.
pub(super) open spec fn below(floor: Option<i64>, at: Option<i64>) -> bool {
    match (floor, at) { (Some(floor), Some(at)) => at < floor, _ => false }
}

}

/// Whether a reply may name a site or evidence of a refusal. Only a refusal has either.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (has_fields && !refused)))]
pub(super) fn fields_fit(has_fields: bool, refused: bool) -> bool {
    !has_fields || refused
}

/// Whether an applied answer may follow what was announced. Without a digest it only reports the head, which decides nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!has_digest && announced)))]
pub(super) fn applied_fits(has_digest: bool, announced: bool) -> bool {
    has_digest || !announced
}

/// Whether the parts of an erased answer agree. A signed one has its frame, its seal and its time, and an unsigned one has none of
/// them and no commit proof. No answer stands at position zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> framed == sealed && framed == timed && (committed ==> framed) && position != Some(0u64),
))]
pub(super) fn erased_fits(framed: bool, sealed: bool, timed: bool, committed: bool, position: Option<u64>) -> bool {
    let placed = match position {
        Some(at) => at > 0,
        None => true,
    };
    framed == sealed && framed == timed && (framed || !committed) && placed
}

/// Whether the cut of a reply can be that of a decision, where the reply is one. A decision has a positive position and a time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (decided && (position == 0 || !timed))))]
pub(super) fn cut_fits(decided: bool, position: u64, timed: bool) -> bool {
    !decided || (position > 0 && timed)
}

/// Whether the evidence of a recorded refusal is complete. `salt` is the length of the salt of its decision opening.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> sealed && framed && salt == Some(32usize)))]
pub(super) fn proves_refusal(sealed: bool, framed: bool, salt: Option<usize>) -> bool {
    match salt {
        Some(len) => sealed && framed && len == 32,
        None => false,
    }
}

/// Whether the assigned time lies before the window of the request.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> below(floor, at)))]
pub(super) fn is_early(floor: Option<i64>, at: Option<i64>) -> bool {
    match (floor, at) {
        (Some(floor), Some(at)) => at < floor,
        _ => false,
    }
}

/// Whether a refusal is bound to its record: it appended something, its class fits its time, and its evidence is complete.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (appended_nothing || !class_fits || !proven)))]
pub(super) fn is_bound(appended_nothing: bool, class_fits: bool, proven: bool) -> bool {
    !appended_nothing && class_fits && proven
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn an_erased_answer_is_signed_in_every_part_or_in_none() {
        assert!(erased_fits(true, true, true, true, Some(1)) && erased_fits(false, false, false, false, None));
        for (framed, sealed, timed, committed) in
            [(true, false, true, false), (true, true, false, false), (false, false, true, false), (false, false, false, true)]
        {
            assert!(!erased_fits(framed, sealed, timed, committed, Some(1)));
        }
        assert!(!erased_fits(true, true, true, false, Some(0)));
    }

    #[test]
    fn a_window_takes_its_floor() {
        assert!(is_early(Some(5), Some(4)) && !is_early(Some(5), Some(5)));
        assert!(!is_early(None, Some(4)) && !is_early(Some(5), None));
    }
}
