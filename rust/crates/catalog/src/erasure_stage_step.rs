//! How far the physical removal of a database goes to meet its deadlines, and which writes it refuses meanwhile.
//!
//! A table that cannot be read may owe more than anybody knows. So nothing is said to be in time while there is one. But it can
//! stay unreadable for days, and the other tables have done nothing: the refusal of every write ends once what could be read is in
//! time, and goes on for the unread table alone, so that what it may owe does not grow. Verus area `erasure_stage`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How far the removal job has gone to meet a database's deadlines.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ErasureStage {
    /// Every projected finish is inside its deadline.
    OnTrack,
    /// A projected finish was past its deadline: the job alerts and runs its rewrites ahead of every other job, earliest
    /// deadline first. Writes are admitted, except those to a table whose refusal went on when a throttle ended.
    Reprioritized,
    /// Reprioritization did not bring the projection inside the deadlines: the database's writes are refused.
    Throttled,
}

/// The stage after an evaluation at `stage`. `in_time` says that every rewrite of the files that could be read ends inside its
/// deadline, `all_read` that every table could be read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        in_time ==> !(out is Throttled),
        out is OnTrack ==> in_time && (all_read || stage is OnTrack),
        out is Throttled ==> !in_time && !(stage is OnTrack),
        in_time && all_read ==> out is OnTrack,
        in_time && stage is OnTrack ==> out is OnTrack,
        !in_time && !(stage is OnTrack) ==> out is Throttled,
))]
pub(crate) fn stage_after(stage: ErasureStage, in_time: bool, all_read: bool) -> ErasureStage {
    match stage {
        ErasureStage::OnTrack => if in_time { ErasureStage::OnTrack } else { ErasureStage::Reprioritized },
        ErasureStage::Reprioritized | ErasureStage::Throttled => {
            if !in_time { ErasureStage::Throttled } else if all_read { ErasureStage::OnTrack } else { ErasureStage::Reprioritized }
        }
    }
}

/// Whether an evaluation that went from `before` to `after` leaves the writes to one table refused while the others are taken.
/// `refused` says that they were so before it, and `unread` that the evaluation could not read the table.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out ==> unread && after is Reprioritized && (refused || before is Throttled),
        unread && after is Reprioritized && (refused || before is Throttled) ==> out,
))]
pub(crate) fn refused_alone(before: ErasureStage, after: ErasureStage, refused: bool, unread: bool) -> bool {
    let was_refused = refused || match before {
        ErasureStage::Throttled => true,
        ErasureStage::OnTrack | ErasureStage::Reprioritized => false,
    };
    let eased = match after {
        ErasureStage::Reprioritized => true,
        ErasureStage::OnTrack | ErasureStage::Throttled => false,
    };
    was_refused && eased && unread
}

#[cfg(test)]
mod tests {
    use super::{ErasureStage::{OnTrack, Reprioritized, Throttled}, *};

    #[test]
    fn a_throttle_ends_once_what_could_be_read_is_in_time() {
        assert_eq!(stage_after(Throttled, true, false), Reprioritized);
        assert_eq!(stage_after(Throttled, true, true), OnTrack);
        for all_read in [true, false] {
            assert_eq!(stage_after(OnTrack, false, all_read), Reprioritized, "the first late projection refuses nothing");
            assert_eq!((stage_after(Reprioritized, false, all_read), stage_after(Throttled, false, all_read)), (Throttled, Throttled));
            assert_eq!(stage_after(OnTrack, true, all_read), OnTrack);
        }
        assert_eq!((stage_after(Reprioritized, true, false), stage_after(Reprioritized, true, true)), (Reprioritized, OnTrack));
    }

    #[test]
    fn only_an_unread_table_that_was_refused_stays_refused() {
        assert!(refused_alone(Throttled, Reprioritized, false, true) && refused_alone(Reprioritized, Reprioritized, true, true));
        assert!(!refused_alone(Throttled, Reprioritized, true, false), "a table that was read again");
        assert!(!refused_alone(Reprioritized, Reprioritized, false, true), "no throttle stood when it became unreadable");
        assert!(!refused_alone(Reprioritized, Throttled, true, true), "then every write is refused");
    }
}
