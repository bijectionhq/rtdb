//! Pure verified decision steps for `database_scope.rs`.
//!
//! Covers sweep budget clamping and gating, pre-barrier retirement passes, park/resume control transitions,
//! key-observation classification, parked retirement probes, history-walk dispatch, and restore settlement steps.
//!
//! `verification/verus/log_engine_steps` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Bounded page limit and delete budget for one key-retirement pass.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct SweepLimits {
    pub page_limit: usize,
    pub budget: usize,
}

/// Computes bounded page and delete limits for a key sweep.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        max_page >= 1,
    ensures
        1 <= out.page_limit <= max_page,
        out.page_limit == if page_limit < 1 { 1 } else if page_limit > max_page { max_page } else { page_limit },
        out.budget <= max_budget,
        out.budget == if max_deletes < max_budget { max_deletes } else { max_budget },
))]
pub fn sweep_limits(
    page_limit: usize,
    max_deletes: usize,
    max_page: usize,
    max_budget: usize,
) -> SweepLimits {
    let clamped_page = if page_limit < 1 {
        1
    } else if page_limit > max_page {
        max_page
    } else {
        page_limit
    };
    let clamped_budget = if max_deletes < max_budget {
        max_deletes
    } else {
        max_budget
    };
    SweepLimits {
        page_limit: clamped_page,
        budget: clamped_budget,
    }
}

/// Decision before reading or executing a terminal key-sweep page.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum TerminalSweepGate {
    ForeignDb,
    NoPort,
    Proceed,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is ForeignDb <==> !same_db,
        out is NoPort <==> same_db && !has_port,
        out is Proceed <==> same_db && has_port,
))]
pub fn terminal_sweep_gate(same_db: bool, has_port: bool) -> TerminalSweepGate {
    if !same_db {
        TerminalSweepGate::ForeignDb
    } else if !has_port {
        TerminalSweepGate::NoPort
    } else {
        TerminalSweepGate::Proceed
    }
}

/// Only a reconciled last page with a quiet prefix can proceed to the final page check.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Prefix<C> {
    Restart,
    Continue(C, bool),
    Last,
}

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn progress<C>(complete: bool, next: Option<C>, prior: bool, work: bool) -> Prefix<C> {
        match next {
            Some(cursor) if complete => Prefix::Continue(cursor, prior || work),
            None if complete && !prior => Prefix::Last,
            _ => Prefix::Restart,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == progress(complete, next, prior, work),
))]
pub fn sweep_prefix<C>(complete: bool, next: Option<C>, prior: bool, work: bool) -> Prefix<C> {
    if !complete { return Prefix::Restart; }
    if let Some(cursor) = next {
        return Prefix::Continue(cursor, prior || work);
    }
    if prior { Prefix::Restart } else { Prefix::Last }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn sweep_prefix_requires_reconciliation_and_carries_work_until_restart() {
    assert_eq!(sweep_prefix(false, Some(1), false, false), Prefix::Restart);
    assert_eq!(sweep_prefix(true, Some(1), false, true), Prefix::Continue(1, true));
    assert_eq!(sweep_prefix(true, Some(2), true, false), Prefix::Continue(2, true));
    assert_eq!(sweep_prefix(true, None::<u64>, true, false), Prefix::Restart);
    assert_eq!(sweep_prefix(true, None::<u64>, false, true), Prefix::Last);
}

/// Decision after listing an unretired terminal key page.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum TerminalPageAction {
    Empty,
    ZeroBudget,
    Retire,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Empty <==> empty_page,
        out is ZeroBudget <==> !empty_page && budget == 0,
        out is Retire <==> !empty_page && budget > 0,
))]
pub fn terminal_page_action(empty_page: bool, budget: usize) -> TerminalPageAction {
    if empty_page {
        TerminalPageAction::Empty
    } else if budget == 0 {
        TerminalPageAction::ZeroBudget
    } else {
        TerminalPageAction::Retire
    }
}

/// Decision before starting a pre-barrier residual key retirement pass.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PreBarrierGate {
    ForeignScope,
    ZeroBudget,
    Proceed { page_limit: usize, budget: usize },
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        max_page >= 1,
    ensures
        out is ForeignScope <==> !(same_db && same_domain),
        out is ZeroBudget <==> same_db && same_domain && (max_deletes == 0 || max_budget == 0),
        out matches PreBarrierGate::Proceed { page_limit: p, budget: b } ==> (
            same_db && same_domain && 1 <= p <= max_page && 1 <= b <= max_budget
        ),
))]
pub fn pre_barrier_gate(
    same_db: bool,
    same_domain: bool,
    page_limit: usize,
    max_deletes: usize,
    max_page: usize,
    max_budget: usize,
) -> PreBarrierGate {
    if !same_db || !same_domain {
        PreBarrierGate::ForeignScope
    } else {
        let limits = sweep_limits(page_limit, max_deletes, max_page, max_budget);
        if limits.budget == 0 {
            PreBarrierGate::ZeroBudget
        } else {
            PreBarrierGate::Proceed {
                page_limit: limits.page_limit,
                budget: limits.budget,
            }
        }
    }
}

/// Decision for one candidate segment in a pre-barrier retirement pass.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PreBarrierItemStep {
    BudgetReached,
    DeleteDead,
    ReconcileState,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is BudgetReached <==> attempts >= budget,
        out is DeleteDead <==> attempts < budget && has_dead_key,
        out is ReconcileState <==> attempts < budget && !has_dead_key,
))]
pub fn pre_barrier_item_step(
    attempts: usize,
    budget: usize,
    has_dead_key: bool,
) -> PreBarrierItemStep {
    if attempts >= budget {
        PreBarrierItemStep::BudgetReached
    } else if has_dead_key {
        PreBarrierItemStep::DeleteDead
    } else {
        PreBarrierItemStep::ReconcileState
    }
}

/// Precondition check for resuming a parked head into a seated writer.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ResumePrecondition {
    AlreadyHot,
    InvalidBasis,
    Ready,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is AlreadyHot <==> is_hot,
        out is InvalidBasis <==> !is_hot && (!is_cold || !same_pool),
        out is Ready <==> !is_hot && is_cold && same_pool,
))]
pub fn resume_precondition(
    is_hot: bool,
    is_cold: bool,
    same_pool: bool,
) -> ResumePrecondition {
    if is_hot {
        ResumePrecondition::AlreadyHot
    } else if !is_cold || !same_pool {
        ResumePrecondition::InvalidBasis
    } else {
        ResumePrecondition::Ready
    }
}

/// Whether a failed/unknown Resume seal was already landed by a prior interchangeable wake.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> is_this_wake && prepared_resume,
))]
pub fn resume_replayed(is_this_wake: bool, prepared_resume: bool) -> bool {
    is_this_wake && prepared_resume
}

/// Whether a park CAS retries over a HeadMoved refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> head_moved && !decides,
))]
pub fn park_retries_move(head_moved: bool, decides: bool) -> bool {
    head_moved && !decides
}

/// Whether a complete-walk segment entry is admissible into the index map.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> consistent && same_db && !duplicate,
))]
pub fn complete_walk_entry_valid(consistent: bool, same_db: bool, duplicate: bool) -> bool {
    consistent && same_db && !duplicate
}

/// Normalized observation category from `SegmentKeys::observe_retirement`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum KeyObsKind {
    Retired,
    Present,
    Absent,
    Unsettled,
}

/// Classified `SegmentKeyState` tag produced from a key-home observation.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum KeyStateTag {
    Tombstoned,
    Live,
    Missing,
    Unsettled,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Tombstoned <==> obs is Retired,
        out is Live <==> obs is Present,
        out is Missing <==> obs is Absent,
        out is Unsettled <==> obs is Unsettled,
))]
pub fn classify_key_observation(obs: KeyObsKind) -> KeyStateTag {
    match obs {
        KeyObsKind::Retired => KeyStateTag::Tombstoned,
        KeyObsKind::Present => KeyStateTag::Live,
        KeyObsKind::Absent => KeyStateTag::Missing,
        KeyObsKind::Unsettled => KeyStateTag::Unsettled,
    }
}

/// Decision for a parked segment retirement probe after initial keeper description.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ParkedProbeAction {
    ReturnProbe,
    ReadSealed,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is ReadSealed <==> is_undropped && is_live,
        out is ReturnProbe <==> !is_undropped || !is_live,
))]
pub fn parked_probe_action(is_undropped: bool, is_live: bool) -> ParkedProbeAction {
    if is_undropped && is_live {
        ParkedProbeAction::ReadSealed
    } else {
        ParkedProbeAction::ReturnProbe
    }
}

/// Whether `name_checkpoint` refusal on a parked segment leaves it undropped rather than failing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> not_found || punctured || lapsed,
))]
pub fn parked_name_defers(
    not_found: bool,
    punctured: bool,
    lapsed: bool,
) -> bool {
    not_found || punctured || lapsed
}

/// Whether a lineage stamp update is admitted for the observed head.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> same_epoch && takes_stamp,
))]
pub fn lineage_stamp_admitted(same_epoch: bool, takes_stamp: bool) -> bool {
    same_epoch && takes_stamp
}

/// Whether a `gone_segment` lookup asks the successor for checkpoint coverage.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> same_db && (dropped || lapsed),
))]
pub fn gone_asks_coverage(dropped: bool, lapsed: bool, same_db: bool) -> bool {
    same_db && (dropped || lapsed)
}

/// Whether a head-walk step descends further below the current segment.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> at < base && has_predecessor,
))]
pub fn walk_descends(at: u64, base: u64, has_predecessor: bool) -> bool {
    at < base && has_predecessor
}

/// Decision for a hidden-restore fence attempt before querying quorum fences.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum HiddenFenceStep {
    Settles,
    QueryQuorum,
    Refuse,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Settles <==> fence_ok,
        out is QueryQuorum <==> !fence_ok && unknown_keepers,
        out is Refuse <==> !fence_ok && !unknown_keepers,
))]
pub fn hidden_fence_step(fence_ok: bool, unknown_keepers: bool) -> HiddenFenceStep {
    if fence_ok {
        HiddenFenceStep::Settles
    } else if unknown_keepers {
        HiddenFenceStep::QueryQuorum
    } else {
        HiddenFenceStep::Refuse
    }
}
