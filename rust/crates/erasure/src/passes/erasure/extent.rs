//! What shows that every frame of a member's log that an erase covers is destroyed: its segment was dropped and its key
//! destroyed, with each lease on the key over.
//!
//! Verus area `log_extent`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the head says of a member's log.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum LogState {
    Absent,
    /// A writer appends to it.
    Serving,
    /// The next wake opens a new segment.
    Parked,
    /// `empty` is that it ended without a segment of its own.
    Ended { empty: bool },
    /// It ended in a declared loss. Its last segment can hold frames above the recorded end.
    Lost,
}

/// A record that every key of a log is destroyed. A lease can still open one while `leased`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Whole {
    pub(super) end: u64,
    pub(super) leased: bool,
}

/// The evidence that a review can hold.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Evidence {
    /// The settled disposal of the member.
    Disposed(Whole),
    /// A complete listing of the keys of the log. It says nothing of a key that a writer made since.
    Listed { log: LogState, whole: Whole },
    /// The settled drops of the segments of a lost log, the lost one included.
    LossSettled { log: LogState, whole: Whole },
    /// The log wrote nothing: `drops` rows stand in its drop journal, and `rooted` is that it has a checkpoint of its own.
    /// `lower` is the least time that a frame appended after this observation can have, and `erased` the time of the erase.
    Unwritten { log: LogState, lower: i64, erased: i64, drops: usize, rooted: bool },
    /// The journal shows each frame below `standing` destroyed, and `through` bounds the frames that the erase covers.
    Dropped { through: u64, standing: u64 },
}

/// Why evidence shows nothing yet.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Kept {
    /// A lease on a destroyed key is not over.
    Leased,
    /// The evidence does not speak for a log in this state.
    Unproven,
    /// A covered frame can lie in a segment whose drop is not settled.
    Standing,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn over(log: LogState) -> bool {
    match log {
        LogState::Absent => true,
        LogState::Serving => false,
        LogState::Parked => false,
        LogState::Ended { .. } => true,
        LogState::Lost => true,
    }
}

/// No writer appends to the log below its recorded end.
pub(super) open spec fn closed(log: LogState) -> bool {
    match log {
        LogState::Absent => false,
        LogState::Serving => false,
        LogState::Parked => true,
        LogState::Ended { .. } => true,
        LogState::Lost => false,
    }
}

/// The log is as its birth left it.
pub(super) open spec fn blank(log: LogState) -> bool {
    match log {
        LogState::Absent => false,
        LogState::Serving => false,
        LogState::Parked => true,
        LogState::Ended { empty } => empty,
        LogState::Lost => false,
    }
}

pub(super) open spec fn shows(evidence: Evidence) -> Option<u64> {
    match evidence {
        Evidence::Disposed(whole) => if whole.leased { None } else { Some(whole.end) },
        Evidence::Listed { log, whole } => if over(log) && !whole.leased { Some(whole.end) } else { None },
        Evidence::LossSettled { log, whole } => if log is Lost && !whole.leased { Some(whole.end) } else { None },
        Evidence::Unwritten { log, lower, erased, drops, rooted } =>
            if blank(log) && erased < lower && drops == 0 && !rooted { Some(0) } else { None },
        Evidence::Dropped { through, standing } => if through < standing { Some(through) } else { None },
    }
}

}

/// Whether no writer opens the log again, so that a listing of its keys can be complete.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == over(log)))]
pub(super) fn is_over(log: LogState) -> bool {
    match log {
        LogState::Absent | LogState::Ended { .. } | LogState::Lost => true,
        LogState::Serving | LogState::Parked => false,
    }
}

/// The recorded end of a log that no writer appends to, where a frame above it is appended after the erase at `erased`.
/// `lower` is the least time that a frame can have which is appended after the head was read. The recorded end of a lost log
/// bounds nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if closed(log) && erased < lower { Some(recorded) } else { None }),
))]
pub(super) fn closed_end(log: LogState, recorded: u64, lower: i64, erased: i64) -> Option<u64> {
    let closed = match log {
        LogState::Parked | LogState::Ended { .. } => true,
        LogState::Absent | LogState::Serving | LogState::Lost => false,
    };
    if closed && erased < lower { Some(recorded) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out { Ok(end) => !whole.leased && end == whole.end, Err(kept) => whole.leased && kept is Leased },
))]
fn unleased(whole: Whole) -> Result<u64, Kept> {
    if whole.leased { Err(Kept::Leased) } else { Ok(whole.end) }
}

/// The position through which the evidence shows each covered frame destroyed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out { Ok(through) => shows(evidence) == Some(through), Err(_) => shows(evidence) is None },
))]
pub(super) fn destroyed(evidence: Evidence) -> Result<u64, Kept> {
    match evidence {
        Evidence::Disposed(whole) => unleased(whole),
        Evidence::Listed { log, whole } => {
            if !is_over(log) { return Err(Kept::Unproven); }
            unleased(whole)
        }
        Evidence::LossSettled { log, whole } => match log {
            LogState::Lost => unleased(whole),
            LogState::Absent | LogState::Serving | LogState::Parked | LogState::Ended { .. } => Err(Kept::Unproven),
        },
        Evidence::Unwritten { log, lower, erased, drops, rooted } => {
            let blank = match log {
                LogState::Parked => true,
                LogState::Ended { empty } => empty,
                LogState::Absent | LogState::Serving | LogState::Lost => false,
            };
            if blank && erased < lower && drops == 0 && !rooted { Ok(0) } else { Err(Kept::Unproven) }
        }
        Evidence::Dropped { through, standing } => if through < standing { Ok(through) } else { Err(Kept::Standing) },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LOGS: [LogState; 6] = [
        LogState::Absent, LogState::Serving, LogState::Parked, LogState::Ended { empty: false }, LogState::Ended { empty: true },
        LogState::Lost,
    ];

    #[test]
    fn a_record_of_the_whole_log_counts_only_for_a_log_that_is_over_and_past_its_leases() {
        for leased in [false, true] {
            let whole = Whole { end: 9, leased };
            let past = if leased { Err(Kept::Leased) } else { Ok(9) };
            assert_eq!(destroyed(Evidence::Disposed(whole)), past);
            for log in LOGS {
                let live = matches!(log, LogState::Serving | LogState::Parked);
                assert_eq!(destroyed(Evidence::Listed { log, whole }), if live { Err(Kept::Unproven) } else { past }, "{log:?}");
                let lost = log == LogState::Lost;
                assert_eq!(destroyed(Evidence::LossSettled { log, whole }), if lost { past } else { Err(Kept::Unproven) }, "{log:?}");
            }
        }
    }

    #[test]
    fn a_log_wrote_nothing_only_while_its_birth_is_all_it_has() {
        let unwritten = |log, lower, drops, rooted| destroyed(Evidence::Unwritten { log, lower, erased: 10, drops, rooted });
        for log in LOGS {
            let blank = matches!(log, LogState::Parked | LogState::Ended { empty: true });
            assert_eq!(unwritten(log, 11, 0, false).is_ok(), blank, "{log:?}");
        }
        assert_eq!(unwritten(LogState::Parked, 10, 0, false), Err(Kept::Unproven), "a wake can still commit at the erase's time");
        assert_eq!(unwritten(LogState::Parked, 11, 1, false), Err(Kept::Unproven));
        assert_eq!(unwritten(LogState::Parked, 11, 0, true), Err(Kept::Unproven));
    }

    #[test]
    fn the_journal_counts_only_below_the_first_standing_frame() {
        assert_eq!(destroyed(Evidence::Dropped { through: 9, standing: 10 }), Ok(9));
        assert_eq!(destroyed(Evidence::Dropped { through: 10, standing: 10 }), Err(Kept::Standing));
    }

    #[test]
    fn the_recorded_end_bounds_a_parked_or_ended_log_past_the_erase() {
        for log in LOGS {
            let closed = matches!(log, LogState::Parked | LogState::Ended { .. });
            assert_eq!(closed_end(log, 7, 11, 10), closed.then_some(7), "{log:?}");
            assert_eq!(closed_end(log, 7, 10, 10), None, "{log:?}");
        }
    }
}
