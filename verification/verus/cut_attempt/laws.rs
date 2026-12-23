// What the attempts of one checkpoint keep (`rtdb_writer` `CutTask::checkpoint`).
use crate::cut_attempt::{CheckpointWork, CutIntake, intake_of};
use vstd::prelude::*;

verus! {

/// A search whose next attempt would be refused runs with intake closed, so no write can make that attempt necessary.
proof fn the_last_search_runs_alone(attempt: usize, limit: usize, next: CheckpointWork)
    requires
        attempt < limit,
        attempt + 1 <= usize::MAX,
        intake_of((attempt + 1) as usize, limit, next) is None,
    ensures intake_of(attempt, limit, CheckpointWork::Retention) == Some(CutIntake::FinalRetention),
{
}

/// Every earlier attempt leaves intake open, so a checkpoint closes it for one search at most.
proof fn an_earlier_attempt_leaves_intake_open(attempt: usize, limit: usize, work: CheckpointWork)
    requires attempt + 1 < limit,
    ensures intake_of(attempt, limit, work) == Some(CutIntake::Concurrent),
{
}

/// A published root always gets its scan of segments.
proof fn a_segment_scan_is_never_refused(attempt: usize, limit: usize)
    ensures intake_of(attempt, limit, CheckpointWork::Segments) == Some(CutIntake::Concurrent),
{
}

}
