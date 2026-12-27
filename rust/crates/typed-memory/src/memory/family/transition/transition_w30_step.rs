//! What a seal still grants, which closure a retired slot may keep, and what a retry finds under its name.
//!
//! `verification/verus/w30_c06_steps` mounts this file and `rust/crates/typed-memory` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What is left of a seal's hold. `JustExpired` is the one observation that ends it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum HoldState { Frozen, Held, JustExpired, Closed }

#[cfg(verus_keep_ghost)]
verus! {

/// A freeze has no hold. A hold that lapsed, or that never had an end, is closed.
pub(super) open spec fn hold(kept: bool, expired: bool, bounded: bool, held: bool) -> HoldState {
    if !kept {
        HoldState::Frozen
    } else if expired || !bounded {
        HoldState::Closed
    } else if held {
        HoldState::Held
    } else {
        HoldState::JustExpired
    }
}

pub(super) open spec fn readable(state: HoldState) -> bool {
    state is Frozen || state is Held
}

/// Only genesis carries no stamp.
pub(super) open spec fn stamped(position: u64, timed: bool) -> bool {
    position == 0 <==> !timed
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == hold(kept, expired, bounded, held)))]
pub(super) fn hold_state(kept: bool, expired: bool, bounded: bool, held: bool) -> HoldState {
    if !kept { HoldState::Frozen }
    else if expired || !bounded { HoldState::Closed }
    else if held { HoldState::Held }
    else { HoldState::JustExpired }
}

/// Whether this observation has to be published as the end of the hold.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> state is JustExpired))]
pub(super) fn ends_hold(state: HoldState) -> bool { matches!(state, HoldState::JustExpired) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> readable(state)))]
pub(super) fn is_readable(state: HoldState) -> bool { matches!(state, HoldState::Frozen | HoldState::Held) }

/// A freeze can be read and grants no fork.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> state is Held,
    out ==> readable(state),
))]
pub(super) fn is_forkable(state: HoldState) -> bool { matches!(state, HoldState::Held) }

/// The seal is a ceiling on what can be read through it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> readable(state) && position <= seal))]
pub(super) fn admits_read(state: HoldState, position: u64, seal: u64) -> bool {
    is_readable(state) && position <= seal
}

/// A stored hold can have expired only if it had an end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (expired ==> bounded)))]
pub(super) fn lapse_stands(expired: bool, bounded: bool) -> bool { !expired || bounded }

/// The whole seconds and the rest of a stored duration, unless its seconds pass the range of a duration.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some((seconds, rest)) ==> seconds * 1_000_000_000 + rest == nanos && rest < 1_000_000_000,
    out is None <==> nanos / 1_000_000_000 > u64::MAX,
))]
pub(super) fn duration_parts(nanos: u128) -> Option<(u64, u32)> {
    let seconds = nanos / 1_000_000_000;
    if seconds > u64::MAX as u128 { return None; }
    Some((seconds as u64, (nanos % 1_000_000_000) as u32))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> stamped(position, timed)))]
pub(super) fn cut_stands(position: u64, timed: bool) -> bool { (position == 0) != timed }

/// A successor of the writer keeps its database and takes the very next epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_database && next == epoch + 1))]
pub(super) fn succeeds(same_database: bool, epoch: u64, next: u64) -> bool {
    same_database && epoch < next && next - epoch == 1
}

/// An order that names a fence names the one that stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (named is Some ==> named == held)))]
pub(super) fn fence_stands(named: Option<u64>, held: Option<u64>) -> bool {
    match (named, held) {
        (None, _) => true,
        (Some(_), None) => false,
        (Some(named), Some(held)) => named == held,
    }
}

/// A successor descends from this parent at the expected cut, and is not itself sealed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_root && same_source && descends && !sealed))]
pub(super) fn is_direct(same_root: bool, same_source: bool, descends: bool, sealed: bool) -> bool {
    same_root && same_source && descends && !sealed
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_hold_ends_once_and_a_freeze_never_does() {
        assert_eq!(hold_state(true, false, true, true), HoldState::Held);
        assert_eq!(hold_state(true, false, true, false), HoldState::JustExpired);
        assert_eq!(hold_state(true, true, true, true), HoldState::Closed);
        assert_eq!(hold_state(true, false, false, true), HoldState::Closed);
        assert_eq!(hold_state(false, true, true, false), HoldState::Frozen);
        assert!(!is_forkable(HoldState::Frozen));
        assert!(admits_read(HoldState::Frozen, 7, 7));
        assert!(!admits_read(HoldState::Held, 8, 7));
        assert!(!admits_read(HoldState::JustExpired, 0, 7));
        assert!(!lapse_stands(true, false));
    }

    #[test]
    fn a_stored_duration_keeps_every_nanosecond() {
        assert_eq!(duration_parts(1_999_999_999), Some((1, 999_999_999)));
        let longest = std::time::Duration::MAX.as_nanos();
        assert_eq!(duration_parts(longest), Some((u64::MAX, 999_999_999)));
        assert_eq!(duration_parts(longest + 1), None);
    }

    #[test]
    fn a_closure_keeps_only_a_cut_that_can_exist() {
        assert!(cut_stands(0, false));
        assert!(!cut_stands(0, true));
        assert!(!cut_stands(1, false));
        assert!(frames_stand(3, true, 4, 4));
        assert!(!frames_stand(3, true, 3, 4));
        assert!(!frames_stand(3, true, 5, 4));
        assert!(!target_stands(false, true, 3, true));
        assert!(vacancy_stands(true, false, true));
        assert!(!vacancy_stands(true, true, true));
        assert!(!vacancy_stands(false, false, true));
    }

    #[test]
    fn a_retry_with_a_birth_never_finds_an_unused_slot() {
        assert_eq!(replay_slot(false, false, false, true), ReplaySlot::Vacant);
        assert_eq!(replay_slot(false, false, true, true), ReplaySlot::Missing);
        assert_eq!(replay_slot(true, true, false, false), ReplaySlot::Contradicted);
        assert!(receipt_stands(false, true, false, false));
        assert!(!receipt_stands(true, false, true, false));
    }

    #[test]
    fn a_successor_takes_the_next_epoch_and_a_fence_is_the_one_that_stands() {
        assert!(succeeds(true, 4, 5));
        assert!(!succeeds(true, 4, 6));
        assert!(!succeeds(true, u64::MAX, 0));
        assert!(!succeeds(false, 4, 5));
        assert!(fence_stands(None, Some(3)));
        assert!(!fence_stands(Some(3), None));
        assert!(!fence_stands(Some(3), Some(4)));
        assert!(fence_stands(Some(3), Some(3)));
    }
}
