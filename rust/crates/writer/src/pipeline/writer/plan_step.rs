//! Pure plain-put, maintenance, cut-completion and epoch decisions of the writer loop.
//!
//! `verification/verus/writer_pipeline_steps` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a queued submission relates to an unsettled prefix during maintenance admission.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum MaintenanceClass {
    /// Does not require a settled prefix here (writes, shutdown, move, or controls handled elsewhere).
    Immediate,
    /// Must be refused with the unsettled error when the prefix is unsettled.
    SettledRequired,
    /// Answers `Ok(None)` when the prefix is unsettled.
    JobRoot,
}

/// What maintenance admission does with a submission.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum MaintenanceDecision {
    Dispatch,
    ReplyNone,
    RefuseUnsettled,
}

/// Decides whether a maintenance submission dispatches, answers `None`, or refuses under `settled`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    settled ==> out is Dispatch,
    !settled ==> match class {
        MaintenanceClass::Immediate => out is Dispatch,
        MaintenanceClass::JobRoot => out is ReplyNone,
        MaintenanceClass::SettledRequired => out is RefuseUnsettled,
    },
))]
pub(super) fn admit_maintenance_step(class: MaintenanceClass, settled: bool) -> MaintenanceDecision {
    if settled {
        MaintenanceDecision::Dispatch
    } else {
        match class {
            MaintenanceClass::Immediate => MaintenanceDecision::Dispatch,
            MaintenanceClass::JobRoot => MaintenanceDecision::ReplyNone,
            MaintenanceClass::SettledRequired => MaintenanceDecision::RefuseUnsettled,
        }
    }
}

/// An unsettled prefix refuses the publication even when a cut could queue it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    settled is Ok ==> out == Ok(active),
    settled matches Err(reason) ==> out == Err(reason),
))]
pub(super) fn publication_wait<E>(settled: Result<(), E>, active: bool) -> Result<bool, E> {
    match settled {
        Ok(()) => Ok(active),
        Err(reason) => Err(reason),
    }
}

/// Whether a finishing cut may hand off directly to a successor cut or must drain.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum CutSchedule {
    Drain,
    IfDue,
}

/// A draining trim must not even consult the settled prefix for a successor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (schedule is IfDue)))]
pub(super) fn probe_trim_successor(schedule: CutSchedule) -> bool {
    match schedule {
        CutSchedule::Drain => false,
        CutSchedule::IfDue => true,
    }
}

/// Waiting derived publications force a cut step to drain instead of handing off.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !waiting_empty ==> out is Drain,
    waiting_empty ==> out == requested,
))]
pub(super) fn step_cut_schedule(waiting_empty: bool, requested: CutSchedule) -> CutSchedule {
    if waiting_empty {
        requested
    } else {
        CutSchedule::Drain
    }
}

/// Side-effect flags after a flush cut step finishes.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct CutEffects {
    pub(super) record_overlap: bool,
    pub(super) note_space: bool,
    pub(super) keep_task: bool,
    pub(super) recover_after_failure: bool,
}

/// Computes flow, space-watch, and recovery acts after advancing a cut step.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.record_overlap == is_handoff,
    out.note_space == !is_advance,
    out.keep_task == (succeeded && has_next_task),
    out.recover_after_failure == !(succeeded && has_next_task),
))]
pub(super) fn cut_effects(is_handoff: bool, is_advance: bool, has_next_task: bool, succeeded: bool) -> CutEffects {
    let keep = succeeded && has_next_task;
    CutEffects {
        record_overlap: is_handoff,
        note_space: !is_advance,
        keep_task: keep,
        recover_after_failure: !keep,
    }
}

/// Whether the writer plans an idle flush cut deadline.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (!cut_active && nonzero_max_age && prefix_settled),
))]
pub(super) fn allows_idle_cut(cut_active: bool, nonzero_max_age: bool, prefix_settled: bool) -> bool {
    !cut_active && nonzero_max_age && prefix_settled
}

/// Whether the settled prefix still belongs to `expected_epoch`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (settled_epoch == expected_epoch)))]
pub(super) fn epoch_matches(settled_epoch: u64, expected_epoch: u64) -> bool {
    settled_epoch == expected_epoch
}

/// Whether a router model's erase is settled and logged so the router generation may retire.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (subject_present && !unlogged)))]
pub(super) fn router_purge_settled(subject_present: bool, unlogged: bool) -> bool {
    subject_present && !unlogged
}

/// Whether a receipt reports an erase committed on this database's own log.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (has_erasure && same_database)))]
pub(super) fn tells_own_erase(has_erasure: bool, same_database: bool) -> bool {
    has_erasure && same_database
}

/// A withheld retry status waits only for the erase notice at its own log position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (owed == Some(position))))]
pub(super) fn retry_waits_for_notice(position: u64, owed: Option<u64>) -> bool {
    match owed {
        Some(at) => at == position,
        None => false,
    }
}

/// Bounded burst capacity: expands the default limit to `adaptive_cap` and caps at `max_cap`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= max_cap,
    configured == default_cap ==> out == (if adaptive_cap < max_cap { adaptive_cap } else { max_cap }),
    configured != default_cap ==> out == (if configured < max_cap { configured } else { max_cap }),
))]
pub(super) fn adaptive_burst_capacity(
    configured: usize, default_cap: usize, adaptive_cap: usize, max_cap: usize,
) -> usize {
    let chosen = if configured == default_cap { adaptive_cap } else { configured };
    if chosen < max_cap { chosen } else { max_cap }
}

/// Whether applying a record's sections requires re-reading the writer fold.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (any_rereads_fold || match is_trust_only { Some(v) => v, None => true }),
))]
pub(super) fn needs_writer_fold_reload(any_rereads_fold: bool, is_trust_only: Option<bool>) -> bool {
    any_rereads_fold || match is_trust_only {
        Some(v) => v,
        None => true,
    }
}

/// Whether inherited erases may be masked immediately after a foreground burst.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (!leaving && admits_masks)))]
pub(super) fn post_burst_mask_allowed(leaving: bool, admits_masks: bool) -> bool {
    !leaving && admits_masks
}

/// Whether a non-erasing router commit must be refused because the erase ledger moved past its plan.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (!is_erase && ledger_overtaken)))]
pub(super) fn router_overtaken_refused(is_erase: bool, ledger_overtaken: bool) -> bool {
    !is_erase && ledger_overtaken
}

/// Whether the flush flow window has reached zero and applies backpressure.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (window == 0)))]
pub(super) fn flush_window_exhausted(window: usize) -> bool {
    window == 0
}

/// Whether a settled prefix with no active cut has flush bytes due.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (cut_none && policy_bytes_due)))]
pub(super) fn settled_bytes_due(cut_none: bool, policy_bytes_due: bool) -> bool {
    cut_none && policy_bytes_due
}

/// Only the exact request carried by the permit may use it on its home database.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (same_database && same_request),
))]
pub(super) fn permit_target_matches(same_database: bool, same_request: bool) -> bool {
    same_database && same_request
}

/// Check both branches of a submission for operations reserved to host maintenance.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (!sweep && !expiry && !reclaim && !seed),
))]
pub(super) fn public_submit_allowed(sweep: bool, expiry: bool, reclaim: bool, seed: bool) -> bool {
    !(sweep || expiry || reclaim || seed)
}

/// Followed answers use the installed witness holds when available, otherwise the local holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    installed matches Some(holds) ==> out == holds,
    installed is None ==> out == local,
))]
pub(super) fn select_answer_holds<T>(installed: Option<T>, local: T) -> T {
    match installed {
        Some(holds) => holds,
        None => local,
    }
}

/// A cached miss is evidence only for the requested key at this acknowledged cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same_cut && has_key)))]
pub(super) fn reuse_receipt_read(same_cut: bool, has_key: bool) -> bool {
    same_cut && has_key
}

/// Equal cuts alone cannot identify a writer or its durable transaction state.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (generation && durable && cut)))]
pub(super) fn retry_ledger_matches(generation: bool, durable: bool, cut: bool) -> bool {
    generation && durable && cut
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (committed && published)))]
pub(super) fn horizon_visible(committed: bool, published: bool) -> bool {
    committed && published
}

/// A linked history must end at this head and name its recorded predecessor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (linked && match last {
        Some((lost, successor)) => successor == database && predecessor == Some(lost),
        None => false,
    }),
))]
pub(super) fn continues_loss_step(
    linked: bool, last: Option<(u128, u128)>, database: u128, predecessor: Option<u128>,
) -> bool {
    match (last, predecessor) {
        (Some((lost, successor)), Some(prior)) => linked && successor == database && lost == prior,
        _ => false,
    }
}

#[cfg(test)]
mod loss_tests {
    use super::{continues_loss_step, retry_waits_for_notice};

    #[test]
    fn withheld_retry_waits_only_for_its_own_erase_notice() {
        assert!(retry_waits_for_notice(7, Some(7)));
        assert!(!retry_waits_for_notice(7, Some(6)));
        assert!(!retry_waits_for_notice(7, Some(8)));
        assert!(!retry_waits_for_notice(7, None));
    }

    #[test]
    fn receipt_lookup_requires_both_ends_of_the_final_loss_and_a_linked_history() {
        let last = Some((11, 12));
        assert!(continues_loss_step(true, last, 12, Some(11)));
        assert!(!continues_loss_step(false, last, 12, Some(11)));
        assert!(!continues_loss_step(true, None, 12, Some(11)));
        assert!(!continues_loss_step(true, last, 13, Some(11)));
        assert!(!continues_loss_step(true, last, 12, Some(10)));
        assert!(!continues_loss_step(true, last, 12, None));
    }
}

#[cfg(test)]
mod dispatch_tests {
    use super::{CutSchedule, probe_trim_successor, publication_wait, step_cut_schedule};

    #[test]
    fn only_a_settled_publication_can_wait_or_run() {
        assert_eq!(publication_wait::<u8>(Ok(()), true), Ok(true));
        assert_eq!(publication_wait::<u8>(Ok(()), false), Ok(false));
        assert_eq!(publication_wait(Err(7), true), Err(7));
        assert_eq!(publication_wait(Err(9), false), Err(9));
    }

    #[test]
    fn waiting_publications_and_explicit_drains_suppress_the_trim_probe() {
        assert!(probe_trim_successor(step_cut_schedule(true, CutSchedule::IfDue)));
        assert!(!probe_trim_successor(step_cut_schedule(false, CutSchedule::IfDue)));
        assert!(!probe_trim_successor(step_cut_schedule(true, CutSchedule::Drain)));
    }
}
