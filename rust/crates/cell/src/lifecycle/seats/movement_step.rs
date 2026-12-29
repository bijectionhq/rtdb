//! Where the log of a moving database stands, and what each pool does about it.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::leave_run::Place;

/// Where the pool of a database that leaves finds it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ended <==> ended,
    out is Elsewhere <==> !ended && left,
    out is Parked <==> !ended && !left && parked,
))]
pub(super) fn found_at(ended: bool, left: bool, parked: bool) -> Place {
    if ended {
        Place::Ended
    } else if left {
        Place::Elsewhere
    } else if parked {
        Place::Parked
    } else {
        Place::Hot
    }
}

/// Where the destination of a move finds the log.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum LogAt {
    /// The destination does not own it yet.
    Source,
    /// An earlier attempt took it over and did not park it again.
    Taken,
    Parked { through: u64 },
    Over,
}

/// What the destination does next.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Take {
    Adopt,
    Reopen,
    Stands,
    Refuse,
}

/// A move takes the log over as it was parked at `through`, and in no other state.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Stands <==> (at matches LogAt::Parked { through: found } && found == through),
    out is Adopt <==> at is Source,
    out is Reopen <==> at is Taken,
))]
pub(super) fn take(at: LogAt, through: u64) -> Take {
    match at {
        LogAt::Source => Take::Adopt,
        LogAt::Taken => Take::Reopen,
        LogAt::Parked { through: found } if found == through => Take::Stands,
        LogAt::Parked { .. } | LogAt::Over => Take::Refuse,
    }
}

/// Whether the log that the destination took goes on at the end that the move recorded, under a root there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (tip == through && root == through)))]
pub(super) fn is_as_parked(tip: u64, root: u64, through: u64) -> bool { tip == through && root == through }

/// A failed observation proves nothing. An empty slot or a different move proves that the move is over.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (selected == Some(None) || selected == Some(Some(false))),
))]
pub(super) fn move_gone(selected: Option<Option<bool>>) -> bool {
    match selected {
        Some(None) | Some(Some(false)) => true,
        None | Some(Some(true)) => false,
    }
}

/// Neither a failed read nor a missing standing proves that the selected move ended.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match read {
        Ok(Some(held)) => out == (held != Some(true)),
        Ok(None) | Err(_) => !out,
    },
))]
pub(super) fn retire_seen_step<E>(read: Result<Option<Option<bool>>, E>) -> bool {
    let out = match read {
        Ok(selected) => move_gone(selected),
        Err(_) => false,
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        if let Ok(Some(held)) = read {
            match held {
                None | Some(false) | Some(true) => {}
            }
        }
    }
    out
}

#[cfg(test)]
mod retirement_tests {
    use super::retire_seen_step;

    #[test]
    fn only_a_read_standing_can_confirm_release() {
        for (read, gone) in [(Err(()), false), (Ok(None), false), (Ok(Some(None)), true),
            (Ok(Some(Some(true))), false), (Ok(Some(Some(false))), true)] {
            assert_eq!(retire_seen_step(read), gone);
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> parked && (same || (was_suspended && suspended && !quarantined)),
))]
pub(super) fn parked_for_move(parked: bool, same: bool, was_suspended: bool, suspended: bool, quarantined: bool) -> bool {
    parked && (same || (suspended && was_suspended && !quarantined))
}
