//! How far a read reaches: no change above its position or after its time, but every erase.
//!
//! A read keeps the files and live rows of a later head, so what came after its cut is there and must not show. An erase does
//! show, however late it came: otherwise a read of an old cut would answer the erased row. The read's own staged writes lie
//! above its cut and show as well. The Verus area `read_caps` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::Version;
use rtdb_value::timestamp::Timestamp;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The last position and the last system time that a read shows. None sets no limit.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadCaps {
    pub position: Option<Version>,
    pub time: Option<Timestamp>,
}

/// One stored change. What it does not record, no cap can judge.
#[derive(Clone, Copy)]
pub struct Change {
    pub position: Option<u64>,
    pub time: Option<Timestamp>,
    pub erase: bool,
}

/// Why no read can stop at a time.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OutOfHistory {
    BelowFloor,
    PastHead,
}

#[cfg(verus_keep_ghost)]
verus! {

impl ReadCaps {
    pub open spec fn reaches(self, change: Change) -> bool {
        change.erase || (match (self.position, change.position) {
            (Some(cap), Some(position)) => position <= cap.0,
            _ => true,
        } && match (self.time, change.time) {
            (Some(cap), Some(time)) => time.0 <= cap.0,
            _ => true,
        })
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ReadCaps {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.position is None, out.time == basis_time,
    ))]
    pub(crate) fn durable(basis_time: Option<Timestamp>) -> Self {
        Self { position: None, time: basis_time }
    }

    /// Whether the read shows `change`. `staged` says whether the read's own writes hold it, and is asked only of a change
    /// that the caps hide.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires call_requires(staged, ()),
        ensures
            self.reaches(change) ==> out,
            !self.reaches(change) ==> call_ensures(staged, (), out),
    ))]
    pub fn admits<Staged: FnOnce() -> bool>(self, change: Change, staged: Staged) -> bool {
        let positioned = match (self.position, change.position) {
            (Some(cap), Some(position)) => position <= cap.0,
            _ => true,
        };
        let timed = match (self.time, change.time) {
            (Some(cap), Some(time)) => time.0 <= cap.0,
            _ => true,
        };
        if change.erase || (positioned && timed) { true } else { staged() }
    }

    /// These caps with no change shown above `position`. A cap that is lower already stays.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|change: Change| #[trigger] out.reaches(change) <==> self.reaches(change)
            && (ReadCaps { position: Some(position), time: None }).reaches(change),
    ))]
    pub fn lowered(self, position: Version) -> Self {
        let position = match self.position {
            Some(held) => if held.0 < position.0 { held } else { position },
            None => position,
        };
        Self { position: Some(position), time: self.time }
    }
}

/// Whether a read can stop at `cap`, in a history held whole from `floor` to the time of its head.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    cap is None ==> out is Ok,
    cap is Some ==> (out is Ok <==> floor.0 <= cap->Some_0.0 && head is Some && cap->Some_0.0 <= head->Some_0.0),
    out == Err::<(), _>(OutOfHistory::BelowFloor) <==> cap is Some && cap->Some_0.0 < floor.0,
))]
pub fn check_time(cap: Option<Timestamp>, floor: Timestamp, head: Option<Timestamp>) -> Result<(), OutOfHistory> {
    let Some(cap) = cap else { return Ok(()) };
    if cap.0 < floor.0 { return Err(OutOfHistory::BelowFloor); }
    match head {
        Some(head) => if cap.0 <= head.0 { Ok(()) } else { Err(OutOfHistory::PastHead) },
        None => Err(OutOfHistory::PastHead),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_erase_shows_above_every_cap_and_a_change_does_not() {
        let caps = ReadCaps { position: Some(Version(5)), time: Some(Timestamp(50)) };
        let change = |position, time| Change { position: Some(position), time: Some(Timestamp(time)), erase: false };
        for (asked, shown) in [
            (change(5, 50), true), (change(6, 50), false), (change(5, 51), false),
            (Change { erase: true, ..change(9, 90) }, true),
            (Change { position: None, ..change(0, 50) }, true),
        ] {
            assert_eq!(caps.admits(asked, || false), shown);
            assert!(caps.admits(asked, || true), "a staged write of the read itself shows");
        }
        assert_eq!(caps.lowered(Version(9)), caps);
        assert_eq!(caps.lowered(Version(3)).position, Some(Version(3)));
    }

    #[test]
    fn a_read_stops_only_inside_the_history() {
        let check = |cap, head: Option<i64>| check_time(Some(Timestamp(cap)), Timestamp(10), head.map(Timestamp));
        assert_eq!(check(9, Some(20)), Err(OutOfHistory::BelowFloor));
        assert_eq!((check(10, Some(20)), check(20, Some(20))), (Ok(()), Ok(())));
        assert_eq!((check(21, Some(20)), check(10, None)), (Err(OutOfHistory::PastHead), Err(OutOfHistory::PastHead)));
        assert_eq!(check_time(None, Timestamp(10), None), Ok(()));
    }
}
