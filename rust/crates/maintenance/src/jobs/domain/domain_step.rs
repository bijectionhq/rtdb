//! Pure Verus-verified job refusal, removal-standing, cold-offload, and execution decisions
//! for `maintenance/src/jobs/domain.rs`.
//!
//! `verification/verus/w10_admr_steps` mounts this file and `rust/crates/maintenance` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Priority classification of a job execution error in `DomainJobs::note_refusal`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RefusalAction {
    NoteJob,
    NoteStarved,
    NoteLate,
    NoteUnbuilt,
    IgnoreInterrupted,
    NoteWarm,
    NoteFiles,
}

/// Erasure removal standing stage mirrored for pure classification.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RemovalStageKind {
    OnTrack,
    Reprioritized,
    Throttled,
}

/// Operator report state derived from `ErasureStage`, unread tables, and measured throughput.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RemovalReportKind {
    WritesRefused,
    TablesRefused,
    Unread,
    Late,
    Slow,
    None,
}

/// Precondition gate for `DomainJobs::build_cold_offload`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ColdOffloadGate {
    Cancelled,
    Disabled,
    Proceed,
}

/// Post-execution finalization step in `DomainJobs::execute_job`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExecuteFinalize {
    Cancelled,
    Publish,
    Skip,
}

/// Priority dispatch for recording a failed job refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        action is NoteJob <==> (!is_compaction && unusable_reply),
        action is NoteStarved <==> (!(!is_compaction && unusable_reply) && memory_exhausted),
        action is NoteLate <==> (!(!is_compaction && unusable_reply) && !memory_exhausted && job_late),
        action is NoteUnbuilt <==> (!(!is_compaction && unusable_reply) && !memory_exhausted && !job_late && is_sections && !interrupted),
        action is IgnoreInterrupted <==> (!(!is_compaction && unusable_reply) && !memory_exhausted && !job_late && is_sections && interrupted),
        action is NoteWarm <==> (!(!is_compaction && unusable_reply) && !memory_exhausted && !job_late && !is_sections && refused_graduation),
        action is NoteFiles <==> (!(!is_compaction && unusable_reply) && !memory_exhausted && !job_late && !is_sections && !refused_graduation),
))]
pub fn classify_job_refusal(
    is_compaction: bool,
    unusable_reply: bool,
    memory_exhausted: bool,
    job_late: bool,
    is_sections: bool,
    interrupted: bool,
    refused_graduation: bool,
) -> RefusalAction {
    if !is_compaction && unusable_reply {
        RefusalAction::NoteJob
    } else if memory_exhausted {
        RefusalAction::NoteStarved
    } else if job_late {
        RefusalAction::NoteLate
    } else if is_sections {
        if !interrupted {
            RefusalAction::NoteUnbuilt
        } else {
            RefusalAction::IgnoreInterrupted
        }
    } else if refused_graduation {
        RefusalAction::NoteWarm
    } else {
        RefusalAction::NoteFiles
    }
}

/// Classifies the removal-behind operator report state.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is WritesRefused <==> (stage is Throttled),
        out is TablesRefused <==> (stage is Reprioritized && has_refusing),
        out is Unread <==> (
            (stage is Reprioritized && !has_refusing && has_unread && witnessed_finishes)
            || (stage is OnTrack && has_unread)
        ),
        out is Late <==> (stage is Reprioritized && !has_refusing && !(has_unread && witnessed_finishes)),
        out is Slow <==> (stage is OnTrack && !has_unread && has_measured),
        out is None <==> (stage is OnTrack && !has_unread && !has_measured),
))]
pub fn classify_removal_report(
    stage: RemovalStageKind,
    has_refusing: bool,
    has_unread: bool,
    witnessed_finishes: bool,
    has_measured: bool,
) -> RemovalReportKind {
    match stage {
        RemovalStageKind::Throttled => RemovalReportKind::WritesRefused,
        RemovalStageKind::Reprioritized => {
            if has_refusing {
                RemovalReportKind::TablesRefused
            } else if has_unread && witnessed_finishes {
                RemovalReportKind::Unread
            } else {
                RemovalReportKind::Late
            }
        }
        RemovalStageKind::OnTrack => {
            if has_unread {
                RemovalReportKind::Unread
            } else if has_measured {
                RemovalReportKind::Slow
            } else {
                RemovalReportKind::None
            }
        }
    }
}

/// The state that an operator is told of for `kind`, out of one for each. `slow` is known only with a measured rate.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        kind is WritesRefused ==> out == Some(writes_refused),
        kind is TablesRefused ==> out == Some(tables_refused),
        kind is Unread ==> out == Some(unread),
        kind is Late ==> out == Some(late),
        kind is Slow ==> out == slow,
        kind is None ==> out is None,
))]
pub fn reported_state<T>(kind: RemovalReportKind, writes_refused: T, tables_refused: T, unread: T, late: T, slow: Option<T>) -> Option<T> {
    match kind {
        RemovalReportKind::WritesRefused => Some(writes_refused),
        RemovalReportKind::TablesRefused => Some(tables_refused),
        RemovalReportKind::Unread => Some(unread),
        RemovalReportKind::Late => Some(late),
        RemovalReportKind::Slow => slow,
        RemovalReportKind::None => None,
    }
}

/// Why the work of a job came to nothing, out of the three reasons, or `None` where `action` is about files or sections.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        action is NoteJob ==> out == Some(unusable),
        action is NoteStarved ==> out == Some(starved),
        action is NoteLate ==> out == Some(late),
        out is Some <==> action is NoteJob || action is NoteStarved || action is NoteLate,
))]
pub fn lost_work<T>(action: RefusalAction, unusable: T, starved: T, late: T) -> Option<T> {
    match action {
        RefusalAction::NoteJob => Some(unusable),
        RefusalAction::NoteStarved => Some(starved),
        RefusalAction::NoteLate => Some(late),
        RefusalAction::NoteUnbuilt | RefusalAction::IgnoreInterrupted | RefusalAction::NoteWarm | RefusalAction::NoteFiles => None,
    }
}

/// Whether a measured rewrite rate is strictly slower than policy throughput and misses the deadline.
#[cfg_attr(verus_keep_ghost, verus_spec(slow =>
    ensures
        slow == (measured_rate < policy_throughput && !finishes_at_measured),
))]
pub fn measured_rate_is_slow(
    measured_rate: u64,
    policy_throughput: u64,
    finishes_at_measured: bool,
) -> bool {
    measured_rate < policy_throughput && !finishes_at_measured
}

/// Bounded owed-file scan budget step: always admits the first file, then keeps while cumulative bytes `<= budget`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.1 == if prior_bytes as int + file_size as int > u64::MAX as int { u64::MAX } else { (prior_bytes + file_size) as u64 },
        out.0 <==> (prior_bytes == 0 || out.1 <= budget),
))]
pub fn owed_read_within_budget(prior_bytes: u64, file_size: u64, budget: u64) -> (bool, u64) {
    let first = prior_bytes == 0;
    let next = prior_bytes.saturating_add(file_size);
    (first || next <= budget, next)
}

/// Whether `removal_standing` must inspect owed files before evaluating deadlines.
#[cfg_attr(verus_keep_ghost, verus_spec(read =>
    ensures
        read == (evaluate && has_witnessed && !finishes_within),
))]
pub fn should_read_owed_before_judging(
    evaluate: bool,
    has_witnessed: bool,
    finishes_within: bool,
) -> bool {
    evaluate && has_witnessed && !finishes_within
}

/// Whether a table's cold-offload request metadata stays within the 256 KiB bound.
#[cfg_attr(verus_keep_ghost, verus_spec(within =>
    ensures
        within <==> (schema_len as int + table_len as int + ledger_len as int * 40 <= 256 * 1024),
))]
pub fn cold_offload_table_within_limit(
    schema_len: usize,
    table_len: usize,
    ledger_len: usize,
) -> bool {
    let ledger_bytes = ledger_len.saturating_mul(40);
    let total = schema_len.saturating_add(table_len).saturating_add(ledger_bytes);
    total <= 256 * 1024
}

/// Whether `pick_cold_offload` stops packing after adding the current run (odd turn single-run or at cap).
#[cfg_attr(verus_keep_ghost, verus_spec(stop =>
    ensures
        stop == (turn % 2 == 1 || run_count == max_runs),
))]
pub fn pick_cold_offload_stop(turn: u64, run_count: usize, max_runs: usize) -> bool {
    turn % 2 == 1 || run_count == max_runs
}

/// Tracks the minimum admitted version across tainted runs selected for cold offload.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !tainted ==> out == (if has_oldest { Some(current_oldest) } else { None }),
        tainted ==> (
            out matches Some(v)
            && v <= admitted
            && (has_oldest ==> (v <= current_oldest && (v == current_oldest || v == admitted)))
            && (!has_oldest ==> v == admitted)
        ),
))]
pub fn cold_offload_oldest_admitted(
    has_oldest: bool,
    current_oldest: u64,
    admitted: u64,
    tainted: bool,
) -> Option<u64> {
    if !tainted {
        if has_oldest { Some(current_oldest) } else { None }
    } else if has_oldest && current_oldest < admitted {
        Some(current_oldest)
    } else {
        Some(admitted)
    }
}

/// Whether a section build failure is already superseded or recorded on the input trie.
#[cfg_attr(verus_keep_ghost, verus_spec(recorded =>
    ensures
        recorded == (has_held && (held_has_row || !new_has_row)),
))]
pub fn section_failure_already_recorded(
    has_held: bool,
    held_has_row: bool,
    new_has_row: bool,
) -> bool {
    has_held && (held_has_row || !new_has_row)
}

/// Only the first publication stops the builder. A later one leaves the first intact.
#[cfg_attr(verus_keep_ghost, verus_spec(accepted => ensures
    accepted <==> (*old(slot) is None),
    *final(slot) == if *old(slot) is None { Some(record) } else { *old(slot) },
))]
pub(super) fn capture_first<T>(slot: &mut Option<T>, record: T) -> bool {
    if slot.is_some() { return false; }
    *slot = Some(record);
    true
}

/// A captured publication survives the interruption it requested.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    record is Some ==> out == Ok(record),
    record is None && built is Ok ==> out == Ok(None),
    record is None ==> (built matches Err(error) ==> out == Err(error)),
))]
pub(super) fn captured_result<T, E>(record: Option<T>, built: Result<(), E>) -> Result<Option<T>, E> {
    match record {
        Some(publication) => Ok(Some(publication)),
        None => match built {
            Ok(()) => Ok(None),
            Err(error) => Err(error),
        },
    }
}

/// Whether a job root is still live in collection records (not disposed and named by the root register).
#[cfg_attr(verus_keep_ghost, verus_spec(live =>
    ensures
        live == (!disposed && register_names_root),
))]
pub fn root_is_registered(disposed: bool, register_names_root: bool) -> bool {
    !disposed && register_names_root
}

/// Whether a missing root object is an expected collection withdrawal rather than a fault.
#[cfg_attr(verus_keep_ghost, verus_spec(collected =>
    ensures
        collected == (is_not_found && !still_registered),
))]
pub fn root_missing_is_collected(is_not_found: bool, still_registered: bool) -> bool {
    is_not_found && !still_registered
}

/// Precondition gate for `build_cold_offload`.
#[cfg_attr(verus_keep_ghost, verus_spec(gate =>
    ensures
        gate is Cancelled <==> cancelled,
        gate is Disabled <==> (!cancelled && (!has_policy || !has_now)),
        gate is Proceed <==> (!cancelled && has_policy && has_now),
))]
pub fn cold_offload_gate(cancelled: bool, has_policy: bool, has_now: bool) -> ColdOffloadGate {
    if cancelled {
        ColdOffloadGate::Cancelled
    } else if !has_policy || !has_now {
        ColdOffloadGate::Disabled
    } else {
        ColdOffloadGate::Proceed
    }
}

/// Finalization decision for `execute_job` after building a reply.
#[cfg_attr(verus_keep_ghost, verus_spec(step =>
    ensures
        step is Cancelled <==> cancelled,
        step is Publish <==> (!cancelled && is_offered),
        step is Skip <==> (!cancelled && !is_offered),
))]
pub fn finalize_job_execution(cancelled: bool, is_offered: bool) -> ExecuteFinalize {
    if cancelled {
        ExecuteFinalize::Cancelled
    } else if is_offered {
        ExecuteFinalize::Publish
    } else {
        ExecuteFinalize::Skip
    }
}

/// Whether a hot run is masked by an inherited fork cap or a pre-admission fork edge.
#[cfg_attr(verus_keep_ghost, verus_spec(masked =>
    ensures
        masked == (has_inherited_cap || (has_fork_edge && admitted_version == 0)),
))]
pub fn offload_run_masked(
    has_inherited_cap: bool,
    has_fork_edge: bool,
    admitted_version: u64,
) -> bool {
    has_inherited_cap || (has_fork_edge && admitted_version == 0)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::{capture_first, captured_result};

    #[test]
    fn only_the_first_publication_survives_builder_interruption() {
        let mut slot = None;
        assert!(capture_first(&mut slot, 7));
        assert!(!capture_first(&mut slot, 8));
        assert_eq!(captured_result(slot, Err(42)), Ok(Some(7)));
        assert_eq!(captured_result(slot, Ok::<(), i32>(())), Ok(Some(7)));
    }

    #[test]
    fn without_a_publication_the_builder_result_is_preserved() {
        assert_eq!(captured_result::<u8, _>(None, Err(42)), Err(42));
        assert_eq!(captured_result::<u8, i32>(None, Ok(())), Ok(None));
    }
}
