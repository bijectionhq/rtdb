//! Pure step and state-machine decisions for segment drop windows, CAS retries, and disposal settlement.
//!
//! Verus area `collection_steps`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A changed journal row must be installed against the exact reading that produced it.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum JournalWrite<R, T> {
    Complete(Option<R>),
    Create(R),
    Replace(R, T),
}

/// A declined edit or an unchanged row needs no conditional write.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    JournalWrite::Complete(row) => row == proposed && (proposed is None || unchanged),
    JournalWrite::Create(row) => proposed == Some(row) && !unchanged && tag is None,
    JournalWrite::Replace(row, held) => proposed == Some(row) && !unchanged && tag == Some(held),
}))]
pub(crate) fn journal_write_step<R, T>(proposed: Option<R>, unchanged: bool, tag: Option<T>) -> JournalWrite<R, T> {
    match proposed {
        None => JournalWrite::Complete(None),
        Some(row) if unchanged => JournalWrite::Complete(Some(row)),
        Some(row) => match tag {
            None => JournalWrite::Create(row),
            Some(held) => JournalWrite::Replace(row, held),
        },
    }
}

/// Whether a segment journal page fits its requested bound.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum WindowDecision {
    Keep,
    Oversized,
}

/// Whether a live predecessor check rejects the extent, admits a log-beginning extent, or consults the journal.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum PredecessorAdmit {
    Invalid,
    BeginsLog,
    CheckJournal,
}

/// What a single CAS attempt in `RetirementWrite::record` decided.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum RecordCasOutcome {
    Done(bool),
    Retry,
    Conflict,
}

/// What a single step of `write_disposal_ready` decided from `Receipt`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ReadyWriteAction {
    Write,
    Stands,
    Conflict,
}

/// What a terminal key sweep does when a page read fails mid-walk.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum SweepErrorAction {
    SaveCursor,
    KeepCursor,
}

/// Whether a declared-loss log check settles from the journal or stays held.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum LostSettlement {
    Settled,
    Held,
}

/// A restored checkpoint must have room for a full page, a failed row and a continuation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (has_after && has_checkpoint && power_of_two && age < interval
        && pending as int + cap as int + 2 <= usize::MAX as int),
))]
pub(crate) fn resumable_scan(
    has_after: bool, has_checkpoint: bool, power_of_two: bool, age: u64, interval: u64, pending: usize, cap: usize,
) -> bool {
    let room = usize::MAX - pending;
    has_after && has_checkpoint && power_of_two && age < interval && room >= 2 && cap <= room - 2
}

/// A failed page leaves a durable obligation. The continuation itself counts only in the reply.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Some((saved, reported)) => saved as int == prior as int + pending as int + (if failed { 1int } else { 0int })
        && reported as int == saved as int + (if more { 1int } else { 0int }),
    None => prior as int + pending as int + (if failed { 1int } else { 0int })
        + (if more { 1int } else { 0int }) > usize::MAX as int,
}))]
pub(crate) fn page_backlog(prior: usize, pending: usize, failed: bool, more: bool) -> Option<(usize, usize)> {
    if pending > usize::MAX - prior { return None; }
    let rows = prior + pending;
    if failed && rows == usize::MAX { return None; }
    let saved = if failed { rows + 1 } else { rows };
    if more && saved == usize::MAX { return None; }
    let reported = if more { saved + 1 } else { saved };
    Some((saved, reported))
}

/// Refuse an oversized page before reading or following any row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    WindowDecision::Oversized => window_len > cap,
    WindowDecision::Keep => window_len <= cap,
}))]
pub(crate) fn window_overflow(window_len: usize, cap: usize) -> WindowDecision {
    if window_len > cap {
        WindowDecision::Oversized
    } else {
        WindowDecision::Keep
    }
}

/// Decides whether `finish_segment_drops` should persist the cursor at the end of a bounded retry window.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (resumed || more),
))]
pub(crate) fn should_advance_drop_cursor(resumed: bool, more: bool) -> bool {
    resumed || more
}

/// Decides whether a segment's own fenced extent is consistent and begins the log before checking its predecessor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    PredecessorAdmit::Invalid => !consistent || !same_db || !extent_matches_fenced,
    PredecessorAdmit::BeginsLog => consistent && same_db && extent_matches_fenced && begins_log,
    PredecessorAdmit::CheckJournal => consistent && same_db && extent_matches_fenced && !begins_log,
}))]
pub(crate) fn admit_predecessor_extent(
    consistent: bool,
    same_db: bool,
    extent_matches_fenced: bool,
    begins_log: bool,
) -> PredecessorAdmit {
    if !consistent || !same_db || !extent_matches_fenced {
        PredecessorAdmit::Invalid
    } else if begins_log {
        PredecessorAdmit::BeginsLog
    } else {
        PredecessorAdmit::CheckJournal
    }
}

/// Decides the next step of a single CAS attempt when recording a monotone retirement record.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    RecordCasOutcome::Done(has_retired) => (created || (has_existing && merged_present && (merged_same || replaced)))
        && (has_retired == retired_non_empty),
    RecordCasOutcome::Conflict => !created && has_existing && !merged_present,
    RecordCasOutcome::Retry => !created && (!has_existing || (merged_present && !merged_same && !replaced)),
}))]
pub(crate) fn retirement_cas_step(
    created: bool,
    has_existing: bool,
    merged_present: bool,
    merged_same: bool,
    replaced: bool,
    retired_non_empty: bool,
) -> RecordCasOutcome {
    if created {
        RecordCasOutcome::Done(retired_non_empty)
    } else if !has_existing {
        RecordCasOutcome::Retry
    } else if !merged_present {
        RecordCasOutcome::Conflict
    } else if merged_same || replaced {
        RecordCasOutcome::Done(retired_non_empty)
    } else {
        RecordCasOutcome::Retry
    }
}

/// Maps a `Receipt` variant of `Completion::over` to the write action for `DisposalReady`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    ReadyWriteAction::Write => is_create || is_raise,
    ReadyWriteAction::Stands => !is_create && !is_raise && is_stands,
    ReadyWriteAction::Conflict => !is_create && !is_raise && !is_stands,
}))]
pub(crate) fn ready_write_action(is_create: bool, is_raise: bool, is_stands: bool) -> ReadyWriteAction {
    if is_create || is_raise {
        ReadyWriteAction::Write
    } else if is_stands {
        ReadyWriteAction::Stands
    } else {
        ReadyWriteAction::Conflict
    }
}

/// Decides whether a failed key sweep advanced the cursor position and must save it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    SweepErrorAction::SaveCursor => attempted_moved,
    SweepErrorAction::KeepCursor => !attempted_moved,
}))]
pub(crate) fn sweep_error_cursor(attempted_moved: bool) -> SweepErrorAction {
    if attempted_moved {
        SweepErrorAction::SaveCursor
    } else {
        SweepErrorAction::KeepCursor
    }
}

/// Decides whether a declared-loss log has a settled deadline from the drop journal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    LostSettlement::Settled => has_deadline && journal_settled,
    LostSettlement::Held => !has_deadline || !journal_settled,
}))]
pub(crate) fn judge_lost_settlement(has_deadline: bool, journal_settled: bool) -> LostSettlement {
    if has_deadline && journal_settled {
        LostSettlement::Settled
    } else {
        LostSettlement::Held
    }
}

/// Decides whether a loaded segment journal row is settled and may be cached in memory under its tag.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> has_deadline,
))]
pub(crate) fn should_remember_settled_row(has_deadline: bool) -> bool {
    has_deadline
}

/// Decides whether an observed two-region tombstone still needs its journal row acknowledged.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !row_has_deadline,
))]
pub(crate) fn needs_tombstone_acknowledgement(row_has_deadline: bool) -> bool {
    !row_has_deadline
}

/// Decides whether `prepare_settlement` can reuse the observed tag without rewriting the retirement record.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !same_as_observed,
))]
pub(crate) fn seals_require_replace(same_as_observed: bool) -> bool {
    !same_as_observed
}

/// Decides whether a terminal sweep can check journal settlement before scanning remaining keys.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (whole_absent && pending_empty),
))]
pub(crate) fn may_settle_from_journal(whole_absent: bool, pending_empty: bool) -> bool {
    whole_absent && pending_empty
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod journal_tests {
    use super::{JournalWrite, journal_write_step};

    #[test]
    fn only_a_changed_row_writes_against_the_observed_tag() {
        assert_eq!(journal_write_step::<u8, _>(None, false, Some(3)), JournalWrite::Complete(None));
        assert_eq!(journal_write_step(Some(5), true, Some(3)), JournalWrite::Complete(Some(5)));
        assert_eq!(journal_write_step(Some(5), false, None::<u8>), JournalWrite::Create(5));
        assert_eq!(journal_write_step(Some(5), false, Some(3)), JournalWrite::Replace(5, 3));
    }
}
