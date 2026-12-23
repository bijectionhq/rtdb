//! The history floor: what may raise it, from which position a pin holds it, which claims a restore ends, and when a head
//! compacts to a new one.

#![allow(unexpected_cfgs)]

use rtdb_value::timestamp::Timestamp;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A history floor raised by a `HistoryFloorRaised` record: the batch at `position`, whose system time is `time`.
/// Exact cuts below `position` are refused even at `time`; history below `position` is collectable (spec/history.allium `RaiseFloor`).
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub struct RaisedFloor {
    pub position: u64,
    pub time: Timestamp,
}

/// A raise that does not lie above the floor in force.
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub struct NotRaised;

/// A pin renewal names an original position that no earlier record of the pin can have had.
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub struct BadOrigin;

#[cfg(verus_keep_ghost)]
verus! {

/// A pin logged at `position` may say that it holds from `original`: an earlier record of the same line, and above the
/// feed position `after` that it was taken for. A `cursor` keeps its first position while `after` moves on.
pub open spec fn origin_fits(position: u64, original: Option<u64>, after: Option<u64>, cursor: bool) -> bool {
    original matches Some(at) ==> at < position && (!cursor ==> (after matches Some(after) ==> after < at))
}

/// `next` lies above the floor `held`: at a later position, and at no earlier time.
pub open spec fn raises(held: Option<RaisedFloor>, next: RaisedFloor) -> bool {
    match held {
        Some(held) => held.position < next.position && held.time.0 <= next.time.0,
        None => true,
    }
}

/// A read floor `next` passes the floor `held`: metadata between them is compacted.
// lean-link: head_compaction = RTDB.System.Compose.HeadImage.passes
pub open spec fn passing(held: Timestamp, next: Timestamp) -> bool { held.0 < next.0 }

/// A pin taken from a feed or cursor position `after`, or else at `time`, claims nothing above a restore's cap.
pub open spec fn within(after: Option<u64>, time: Timestamp, position: u64, cap: Timestamp) -> bool {
    match after {
        Some(after) => after <= position,
        None => time.0 <= cap.0,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RaisedFloor {
    /// This floor in the place of `held`, which it must lie above.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> raises(held, self),
        out matches Ok(floor) ==> floor == self,
    ))]
    pub fn above(self, held: Option<Self>) -> Result<Self, NotRaised> {
        match held {
            Some(held) => {
                if self.position <= held.position || self.time.0 < held.time.0 { Err(NotRaised) } else { Ok(self) }
            }
            None => Ok(self),
        }
    }
}

/// The version below which the floor `held` keeps no history. A head without one keeps all.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (match held { Some(floor) => floor.position, None => 0 })))]
pub fn floor_position(held: Option<RaisedFloor>) -> u64 {
    match held {
        Some(floor) => floor.position,
        None => 0,
    }
}

/// The position from which a pin logged at `position` holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> origin_fits(position, original, after, cursor),
    out matches Ok(at) ==> at == (match original { Some(original) => original, None => position }) && at <= position,
))]
pub fn pin_origin(position: u64, original: Option<u64>, after: Option<u64>, cursor: bool) -> Result<u64, BadOrigin> {
    match original {
        None => Ok(position),
        Some(at) => {
            if at >= position { return Err(BadOrigin); }
            if let Some(after) = after {
                if !cursor && at <= after { return Err(BadOrigin); }
            }
            Ok(at)
        }
    }
}

/// Whether a head whose read floor moves from `held` to `next` compacts its metadata.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == passing(held, next)))]
pub fn floor_passes(held: Timestamp, next: Timestamp) -> bool { held.0 < next.0 }

/// Whether a pin outlives a restore to the batch at `position`, whose system time is `cap`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == within(after, time, position, cap)))]
pub fn pin_stays(after: Option<u64>, time: Timestamp, position: u64, cap: Timestamp) -> bool {
    match after {
        Some(after) => after <= position,
        None => time.0 <= cap.0,
    }
}

/// Whether a scoped hold outlives a restore to `position`. A `foreign` basis is a version of another line, which the restore
/// does not touch. A hold on this line outlives it as a cursor pin at its basis does.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    foreign ==> out,
    !foreign ==> forall|time: Timestamp, cap: Timestamp| out == #[trigger] within(Some(basis), time, position, cap),
))]
pub fn hold_stays(foreign: bool, basis: u64, position: u64) -> bool { foreign || basis <= position }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_claim_at_the_cap_outlives_the_restore_and_one_above_it_does_not() {
        let cap = Timestamp(50);
        assert!(pin_stays(Some(5), Timestamp(90), 5, cap), "a cursor pin is judged by its position alone");
        assert!(!pin_stays(Some(6), Timestamp(10), 5, cap));
        assert!(pin_stays(None, cap, 5, cap));
        assert!(!pin_stays(None, Timestamp(51), 5, cap));
        assert!(hold_stays(false, 5, 5) && hold_stays(true, 6, 5) && !hold_stays(false, 6, 5));
    }

    #[test]
    fn a_renewal_names_an_earlier_position_above_its_feed_position() {
        assert_eq!(pin_origin(9, None, Some(12), false), Ok(9));
        assert_eq!(pin_origin(9, Some(5), Some(4), false), Ok(5));
        assert_eq!(pin_origin(9, Some(5), Some(5), false), Err(BadOrigin));
        assert_eq!(pin_origin(9, Some(5), Some(7), true), Ok(5), "a cursor moves on from its first position");
        assert_eq!(pin_origin(9, Some(9), None, true), Err(BadOrigin));
    }

    #[test]
    fn a_floor_passes_only_a_lower_one() {
        assert!(floor_passes(Timestamp(1), Timestamp(2)));
        assert!(!floor_passes(Timestamp(2), Timestamp(2)));
        assert!(!floor_passes(Timestamp(3), Timestamp(2)));
    }
}
