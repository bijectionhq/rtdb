//! Worker choice, per-table admission and the outcome of a maintenance pass.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Retry {
    Away,
    Invalid,
    Stop,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn sections(moved: bool, changed: bool, applied: Option<bool>) -> bool {
    moved || changed || applied == Some(false)
}

pub open spec fn admits(cancelled: bool, active: usize, limit: usize) -> bool {
    active < limit && !cancelled
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (workers == 0),
))]
pub(crate) fn local_build(workers: usize) -> bool {
    workers == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (visited > 0),
))]
pub(crate) fn may_yield(visited: usize) -> bool {
    visited != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (owed || retry != Some(false)),
))]
pub(crate) fn retirement_due(owed: bool, retry: Option<bool>) -> bool {
    owed || match retry { None => true, Some(again) => again }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == sections(moved, changed, applied),
))]
pub(crate) fn plan_sections(moved: bool, changed: bool, applied: Option<bool>) -> bool {
    moved || changed || match applied { None => false, Some(done) => !done }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (owed || requests > 0 || unreadable > 0),
))]
pub(crate) fn revisit(owed: bool, requests: usize, unreadable: usize) -> bool {
    owed || requests != 0 || unreadable != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if error is Some { Err(error.unwrap()) } else { Ok(value) },
))]
pub(crate) fn finish<T, E>(value: T, error: Option<E>) -> Result<T, E> {
    match error { None => Ok(value), Some(failure) => Err(failure) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if held is Some { held } else { found },
))]
pub(crate) fn first_error<E>(held: Option<E>, found: Option<E>) -> Option<E> {
    match held { Some(first) => Some(first), None => found }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == admits(cancelled, active, limit),
))]
pub(crate) fn room(cancelled: bool, active: usize, limit: usize) -> bool {
    !cancelled && active < limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (worked && queued > 0),
))]
pub(crate) fn check_stop(worked: bool, queued: usize) -> bool {
    worked && queued != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if away { Retry::Away } else if unusable { Retry::Invalid } else { Retry::Stop },
))]
pub(crate) fn retry_worker(away: bool, unusable: bool) -> Retry {
    if away { Retry::Away } else if unusable { Retry::Invalid } else { Retry::Stop }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (owed || refused),
))]
pub(crate) fn replan_after(owed: bool, refused: bool) -> bool {
    owed || refused
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Attempt {
    Build,
    PublishRecord,
    PublishOffload,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Failure {
    Superseded,
    ReportBuild,
    RefuseLate,
    InspectRecord,
    Propagate,
}

/// A newer ledger supersedes any result. Only a record publication can carry a file refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Superseded <==> overtaken,
        out is ReportBuild <==> (!overtaken && attempt is Build),
        out is RefuseLate <==> (!overtaken && !(attempt is Build) && late),
        out is InspectRecord <==> (!overtaken && attempt is PublishRecord && !late),
        out is Propagate <==> (!overtaken && attempt is PublishOffload && !late),
))]
pub(crate) fn remote_failure(attempt: Attempt, overtaken: bool, late: bool) -> Failure {
    if overtaken { return Failure::Superseded; }
    match attempt {
        Attempt::Build => Failure::ReportBuild,
        Attempt::PublishRecord => if late { Failure::RefuseLate } else { Failure::InspectRecord },
        Attempt::PublishOffload => if late { Failure::RefuseLate } else { Failure::Propagate },
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum RecordFailure {
    RefuseFiles,
    Replan,
    Propagate,
}

/// Account for a named file even on a job that the next pass will otherwise plan again.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is RefuseFiles <==> unaccounted,
        out is Replan <==> (!unaccounted && (section || cold_section || cold_erase)),
        out is Propagate <==> (!unaccounted && !section && !cold_section && !cold_erase),
))]
pub(crate) fn record_failure(unaccounted: bool, section: bool, cold_section: bool, cold_erase: bool) -> RecordFailure {
    if unaccounted { return RecordFailure::RefuseFiles; }
    if section || cold_section || cold_erase { RecordFailure::Replan } else { RecordFailure::Propagate }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn ledger_conflict_precedes_lateness_and_only_records_need_file_evidence() {
        for attempt in [Attempt::Build, Attempt::PublishRecord, Attempt::PublishOffload] {
            assert!(matches!(remote_failure(attempt, true, true), Failure::Superseded));
        }
        assert!(matches!(remote_failure(Attempt::Build, false, true), Failure::ReportBuild));
        assert!(matches!(remote_failure(Attempt::PublishRecord, false, true), Failure::RefuseLate));
        assert!(matches!(remote_failure(Attempt::PublishOffload, false, true), Failure::RefuseLate));
        assert!(matches!(remote_failure(Attempt::PublishRecord, false, false), Failure::InspectRecord));
        assert!(matches!(remote_failure(Attempt::PublishOffload, false, false), Failure::Propagate));
    }

    #[test]
    fn a_replanned_job_still_reports_unaccounted_files() {
        for (section, cold, erase) in [(true, false, false), (false, true, false), (false, false, true)] {
            assert!(matches!(record_failure(true, section, cold, erase), RecordFailure::RefuseFiles));
            assert!(matches!(record_failure(false, section, cold, erase), RecordFailure::Replan));
        }
        assert!(matches!(record_failure(false, false, false, false), RecordFailure::Propagate));
    }
}
