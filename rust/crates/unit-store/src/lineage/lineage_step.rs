//! Pure verified decision steps for `lineage.rs`.
//!
//! Covers expired-edge settlement accounting, candidate root-pin gating, bounded family-edge
//! pagination and completeness checks, incoming/live birth signal and lost-record classification,
//! ancestry cuts and loss routes, closed-parent fork enumeration, and child-edit retry transitions.
//!
//! `verification/verus/infra_engine_steps` mounts this file and Cargo Verus checks it in-place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Crossing { Limit, Cycle, Inherit(u64) }

/// Check the bound before recording the parent. A crossing can only narrow the inherited cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires visited != limit ==> call_requires(insert, ()),
    ensures
        out is Limit <==> visited == limit,
        out is Cycle ==> visited != limit && call_ensures(insert, (), false),
        out matches Crossing::Inherit(cut) ==> visited != limit && call_ensures(insert, (), true)
            && cut <= through && cut <= source && (cut == through || cut == source),
))]
pub(super) fn cross_parent<F: FnOnce() -> bool>(
    visited: usize, limit: usize, through: u64, source: u64, insert: F,
) -> Crossing {
    if visited == limit {
        Crossing::Limit
    } else if !insert() {
        Crossing::Cycle
    } else {
        Crossing::Inherit(if source < through { source } else { through })
    }
}

/// A fork ends the line even when the fork parent is the database sought.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Some(false) <==> fork_at is Some,
        out == Some(true) <==> fork_at is None && parent == listed,
        out is None <==> fork_at is None && parent != listed,
))]
pub(super) fn loss_continuation(fork_at: Option<u64>, parent: u128, listed: u128) -> Option<bool> {
    if fork_at.is_some() { Some(false) } else if parent == listed { Some(true) } else { None }
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum BirthRoute { Conflict, Terminal, Loss }

/// Every edge preserves the requested cut. Only the source can be reached by a fork.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Terminal <==> at_source && recorded == through && (fork_at is None || fork_at == Some(through)),
        out is Loss <==> !at_source && recorded == through && fork_at is None,
        out is Conflict <==> recorded != through || (fork_at matches Some(at) && (at != through || !at_source)),
))]
pub(super) fn birth_route(through: u64, recorded: u64, fork_at: Option<u64>, at_source: bool) -> BirthRoute {
    if recorded != through {
        return BirthRoute::Conflict;
    }
    if let Some(at) = fork_at {
        if at != through || !at_source { return BirthRoute::Conflict; }
    }
    if at_source { BirthRoute::Terminal } else { BirthRoute::Loss }
}

/// Accounting outcome after trying to settle one expired birth edge.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExpiredEdgeStep {
    SkipUnexpired,
    CountClosed,
    IgnoreAbsent,
    RecordUnsettled,
    RecordError,
}

/// Classifies the outcome of settling one edge during `settle_expired_edges`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is SkipUnexpired <==> !is_expired,
        out is CountClosed <==> is_expired && is_ok && closed,
        out is IgnoreAbsent <==> is_expired && is_ok && !closed && absent,
        out is RecordUnsettled <==> is_expired && is_ok && !closed && !absent,
        out is RecordError <==> is_expired && !is_ok,
))]
pub fn expired_edge_step(
    is_expired: bool,
    is_ok: bool,
    closed: bool,
    absent: bool,
) -> ExpiredEdgeStep {
    if !is_expired {
        ExpiredEdgeStep::SkipUnexpired
    } else if !is_ok {
        ExpiredEdgeStep::RecordError
    } else if closed {
        ExpiredEdgeStep::CountClosed
    } else if absent {
        ExpiredEdgeStep::IgnoreAbsent
    } else {
        ExpiredEdgeStep::RecordUnsettled
    }
}

/// Decision when preparing a candidate fork root pin on a parent's lineage manifest.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PinEdgeGate {
    RejectUnlinked,
    AlreadyPinned,
    RejectConflict,
    PinNewest,
}

/// Decides whether `begin_fork_root_pin` rejects, no-ops, or installs the candidate root as `newest`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is RejectUnlinked <==> (unlinked || (!has_edge && !membership_opens)),
        out is AlreadyPinned <==> !unlinked && (has_edge || membership_opens) && already_pinned,
        out is RejectConflict <==> !unlinked && (has_edge || membership_opens) && !already_pinned && has_pending_unadmitted,
        out is PinNewest <==> !unlinked && (has_edge || membership_opens) && !already_pinned && !has_pending_unadmitted,
))]
pub fn pin_edge_gate(
    unlinked: bool,
    has_edge: bool,
    membership_opens: bool,
    already_pinned: bool,
    has_pending_unadmitted: bool,
) -> PinEdgeGate {
    if unlinked || (!has_edge && !membership_opens) {
        PinEdgeGate::RejectUnlinked
    } else if already_pinned {
        PinEdgeGate::AlreadyPinned
    } else if has_pending_unadmitted {
        PinEdgeGate::RejectConflict
    } else {
        PinEdgeGate::PinNewest
    }
}

/// Bounded page limit for `family_edges`, or `0` when the caller requested zero entries.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires max_page >= 1,
    ensures
        out == if requested < max_page { requested } else { max_page },
        out <= max_page,
        (out == 0) <==> (requested == 0),
))]
pub fn family_edges_limit(requested: usize, max_page: usize) -> usize {
    if requested < max_page {
        requested
    } else {
        max_page
    }
}

/// Precheck for `family_edges` before issuing a physical page listing.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FamilyEdgesPrecheck {
    PendingEdit,
    ZeroLimit,
    Proceed { page_limit: usize },
}

/// Rejects pending child edits and zero limits before `family_edges` reads a listing page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires max_page >= 1,
    ensures
        out is PendingEdit <==> has_pending_edit,
        out is ZeroLimit <==> !has_pending_edit && requested == 0,
        out is Proceed <==> !has_pending_edit && requested >= 1,
        out matches FamilyEdgesPrecheck::Proceed { page_limit: lim } ==> (
            !has_pending_edit && 1 <= lim <= max_page
            && lim == if requested < max_page { requested } else { max_page }
        ),
))]
pub fn family_edges_precheck(
    has_pending_edit: bool,
    requested: usize,
    max_page: usize,
) -> FamilyEdgesPrecheck {
    if has_pending_edit {
        FamilyEdgesPrecheck::PendingEdit
    } else {
        let lim = family_edges_limit(requested, max_page);
        if lim == 0 {
            FamilyEdgesPrecheck::ZeroLimit
        } else {
            FamilyEdgesPrecheck::Proceed { page_limit: lim }
        }
    }
}

/// Validates that a listed page obeys the page limit and does not repeat the requested cursor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (entries_len <= limit && !(has_next && next_equals_after)),
))]
pub fn family_page_valid(
    entries_len: usize,
    limit: usize,
    has_next: bool,
    next_equals_after: bool,
) -> bool {
    entries_len <= limit && !(has_next && next_equals_after)
}

/// Visit count reported by `family_edges` (always at least 1 so pagination makes progress).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 1,
        entries_len == 0 ==> out == 1,
        entries_len > 0 ==> out == entries_len,
))]
pub fn family_page_visits(entries_len: u32) -> u32 {
    if entries_len == 0 { 1 } else { entries_len }
}

/// Whether a child listed in the live `children` index counts as a linked member of `parent`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!unlinked && parent_matches),
))]
pub fn live_child_matches(unlinked: bool, parent_matches: bool) -> bool {
    !unlinked && parent_matches
}

/// Next-cursor transition after processing one page of `family_edges`.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FamilyEdgesNext {
    ContinueLive,
    StartDisposing,
    Incomplete,
    ContinueDisposing,
    Done,
}

/// Advances the `family_edges` state machine after a page read, verifying live and pinned counts at live-end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is ContinueLive <==> is_live_index && has_next,
        out is StartDisposing <==> is_live_index && !has_next && matched == live_children && pinned == edges_len,
        out is Incomplete <==> is_live_index && !has_next && (matched != live_children || pinned != edges_len),
        out is ContinueDisposing <==> !is_live_index && has_next,
        out is Done <==> !is_live_index && !has_next,
))]
pub fn family_edges_next(
    is_live_index: bool,
    has_next: bool,
    matched: u64,
    live_children: u64,
    pinned: u64,
    edges_len: u64,
) -> FamilyEdgesNext {
    if is_live_index {
        if has_next {
            FamilyEdgesNext::ContinueLive
        } else if matched == live_children && pinned == edges_len {
            FamilyEdgesNext::StartDisposing
        } else {
            FamilyEdgesNext::Incomplete
        }
    } else if has_next {
        FamilyEdgesNext::ContinueDisposing
    } else {
        FamilyEdgesNext::Done
    }
}

/// Whether a lineage manifest currently stands without a recorded birth or terminal state.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!over && !born),
))]
pub fn birth_is_unrecorded(over: bool, born: bool) -> bool {
    !over && !born
}

/// Whether an incoming birth's catalog reference under its owner is genuinely lost.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (reference_missing && !birth_refused),
))]
pub fn incoming_reference_lost(reference_missing: bool, birth_refused: bool) -> bool {
    reference_missing && !birth_refused
}

/// Whether `live_birth` has either a written reference or a live child-list entry to inspect.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (has_written || listed),
))]
pub fn live_birth_has_signal(has_written: bool, listed: bool) -> bool {
    has_written || listed
}

/// Whether `live_birth` can confirm linkage from the child's manifest alone or must traverse `leads_to`.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LiveBirthLinkCheck {
    DirectLink,
    CheckLeadsTo,
    Unlinked,
}

/// Decides how `live_birth` determines whether `child` is linked to `parent`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is DirectLink <==> (direct_parent || borrowed_from_parent),
        out is CheckLeadsTo <==> !direct_parent && !borrowed_from_parent && born && !over,
        out is Unlinked <==> !direct_parent && !borrowed_from_parent && !(born && !over),
))]
pub fn live_birth_link_check(
    direct_parent: bool,
    borrowed_from_parent: bool,
    born: bool,
    over: bool,
) -> LiveBirthLinkCheck {
    if direct_parent || borrowed_from_parent {
        LiveBirthLinkCheck::DirectLink
    } else if born && !over {
        LiveBirthLinkCheck::CheckLeadsTo
    } else {
        LiveBirthLinkCheck::Unlinked
    }
}

/// Which secondary birth record `lost_record` should probe when the child's register is intact.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LostRecordProbe {
    CheckReference,
    CheckListEntry,
    CheckBirthRecord,
    None,
}

/// Selects which missing record candidate `lost_record` checks after the register check passes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is CheckReference <==> !has_written && catalog_owned_by_parent,
        out is CheckListEntry <==> !(!has_written && catalog_owned_by_parent) && found_absent && direct_parent && fate_borne,
        out is CheckBirthRecord <==> !(!has_written && catalog_owned_by_parent) && !(found_absent && direct_parent && fate_borne) && has_written,
        out is None <==> !(!has_written && catalog_owned_by_parent) && !(found_absent && direct_parent && fate_borne) && !has_written,
))]
pub fn lost_record_probe(
    has_written: bool,
    catalog_owned_by_parent: bool,
    found_absent: bool,
    direct_parent: bool,
    fate_borne: bool,
) -> LostRecordProbe {
    if !has_written && catalog_owned_by_parent {
        LostRecordProbe::CheckReference
    } else if found_absent && direct_parent && fate_borne {
        LostRecordProbe::CheckListEntry
    } else if has_written {
        LostRecordProbe::CheckBirthRecord
    } else {
        LostRecordProbe::None
    }
}

/// Whether a missing record candidate is reported (suppressed once the child's birth is refused for good).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (missing_confirmed && !birth_refused),
))]
pub fn lost_record_confirmed(missing_confirmed: bool, birth_refused: bool) -> bool {
    missing_confirmed && !birth_refused
}

/// Whether `lost_record` must check for a lost child register.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (born_of_none && (found_present || has_root) && still_unrecorded),
))]
pub fn register_loss_detected(
    born_of_none: bool,
    found_present: bool,
    has_root: bool,
    still_unrecorded: bool,
) -> bool {
    born_of_none && (found_present || has_root) && still_unrecorded
}

/// Initial gate for `forks_of_closed` before inspecting open edges.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClosedForksGate {
    Open,
    UnderWay,
    CheckEdges,
}

/// Decides whether a parent's closed-fork check returns `Open`, `UnderWay`, or inspects edges.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Open <==> (!closed && !unlinked),
        out is UnderWay <==> (closed || unlinked) && (has_pending_edit || born_count != live_children),
        out is CheckEdges <==> (closed || unlinked) && !has_pending_edit && born_count == live_children,
))]
pub fn closed_forks_gate(
    closed: bool,
    unlinked: bool,
    has_pending_edit: bool,
    born_count: u64,
    live_children: u64,
) -> ClosedForksGate {
    if !closed && !unlinked {
        ClosedForksGate::Open
    } else if has_pending_edit || born_count != live_children {
        ClosedForksGate::UnderWay
    } else {
        ClosedForksGate::CheckEdges
    }
}

/// Whether an open edge on a closed parent still blocks finalizing the fork list.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!valid_uuid || (!in_born && !child_unlinked)),
))]
pub fn closed_fork_edge_blocks(valid_uuid: bool, in_born: bool, child_unlinked: bool) -> bool {
    !valid_uuid || (!in_born && !child_unlinked)
}

/// Outcome of `finish_child_edit` once `child_edit_run` returns.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FinishEditStep {
    ReturnOk,
    RetryMoved,
    FailMalformed,
    FailPropagate,
}

/// Maps the raw result of one `child_edit_run` drive into retry vs terminal action.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is ReturnOk <==> finished_ok,
        out is RetryMoved <==> !finished_ok && moved,
        out is FailMalformed <==> !finished_ok && !moved && unsettled,
        out is FailPropagate <==> !finished_ok && !moved && !unsettled,
))]
pub fn finish_edit_step(
    finished_ok: bool,
    moved: bool,
    unsettled: bool,
) -> FinishEditStep {
    if finished_ok {
        FinishEditStep::ReturnOk
    } else if moved {
        FinishEditStep::RetryMoved
    } else if unsettled {
        FinishEditStep::FailMalformed
    } else {
        FinishEditStep::FailPropagate
    }
}

/// Outcome of `change_child` when `current.membership().ended()` holds.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EndedParentOutcome {
    RejectUnlinked,
    AlreadyUnlinked,
}

/// When the parent manifest is already ended, links are rejected while unlinks succeed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is RejectUnlinked <==> is_link,
        out is AlreadyUnlinked <==> !is_link,
))]
pub fn ended_parent_outcome(is_link: bool) -> EndedParentOutcome {
    if is_link {
        EndedParentOutcome::RejectUnlinked
    } else {
        EndedParentOutcome::AlreadyUnlinked
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> parent && open && !unlinked && owner,
))]
pub(crate) fn unfinished_root(parent: bool, open: bool, unlinked: bool, owner: bool) -> bool {
    parent && open && !unlinked && owner
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if unlinked { None } else if same { Some(false) } else if opens { Some(true) } else { None },
))]
pub(crate) fn edge_write(unlinked: bool, same: bool, opens: bool) -> Option<bool> {
    if unlinked { None } else if same { Some(false) } else if opens { Some(true) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> rooted || over,
))]
pub(crate) fn may_settle(rooted: bool, over: bool) -> bool {
    rooted || over
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !loss && expired,
))]
pub(crate) fn attempt_over(loss: bool, expired: bool) -> bool {
    !loss && expired
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if held { Some(false) } else if newest { Some(true) } else { None },
))]
pub(crate) fn admit_pin(held: bool, newest: bool) -> Option<bool> {
    if held { Some(false) } else if newest { Some(true) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> newest && !admitted,
))]
pub(crate) fn pin_pending(newest: bool, admitted: bool) -> bool {
    newest && !admitted
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !recorded && !(non_successor && empty),
))]
pub(crate) fn needs_origin(recorded: bool, non_successor: bool, empty: bool) -> bool {
    !recorded && !(non_successor && empty)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None <==> needed && seen == Some(false),
        out == Some(true) <==> seen is None,
        out == Some(false) <==> seen == Some(true) || (!needed && seen == Some(false)),
))]
pub(crate) fn visit_register(needed: bool, seen: Option<bool>) -> Option<bool> {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(seen is None || seen == Some(true) || seen == Some(false));
    }
    match seen {
        None => Some(true),
        Some(present) => if needed && !present { None } else { Some(false) },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> present || admits,
))]
pub(crate) fn link_allowed(present: bool, admits: bool) -> bool {
    present || admits
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if present { None } else { Some(kind) },
))]
pub(crate) fn missing_record<T>(present: bool, kind: T) -> Option<T> {
    if present { None } else { Some(kind) }
}
