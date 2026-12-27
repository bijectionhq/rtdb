//! Pure decisions for the CAS writes of retirement records and of the disposal receipt.
//!
//! Verus area `collection_steps`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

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

/// Decides whether `prepare_settlement` can reuse the observed tag without rewriting the retirement record.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !same_as_observed,
))]
pub(crate) fn seals_require_replace(same_as_observed: bool) -> bool {
    !same_as_observed
}
