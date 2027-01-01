//! Pure fence-instance soundness, CAS retry budget, phase transition, queue admission,
//! gating, and lease-settlement state machines carved from `lineage::fork_fence`.
//!
//! `verification/verus/w9_cilq_steps` mounts this file and `rust/crates/unit-store` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Tag of a `HeldUnits` variant for pure soundness verification.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HeldUnitsKind {
    Units,
    All,
    AllFor,
}

/// CAS conflict retry decision for `SlotRecord::update`.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CasRetryAction {
    RetryUnlimited,
    RetryRemaining(usize),
    Contended,
}

/// Slot edit action when `ForkFence::take_restore_party` updates the hold queue.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RestoreEditAction {
    Keep,
    Write,
    PushAndWrite,
}

/// Phase-advance decision for `ForkFence::advance`.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdvancePhaseAction {
    NotFound,
    AlreadyTarget,
    Disallowed,
    Transition,
}

/// Slot edit action when an `open_hold` encounters a queue head owned by another request.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QueueBusyAction {
    PushAndWrite,
    WriteOnly,
    KeepOnly,
}

/// Whether an instance belongs to a retention hold (either still holding or publishing a hold's erase).
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (is_hold_phase || has_request_id),
))]
pub fn instance_is_of_hold(is_hold_phase: bool, has_request_id: bool) -> bool {
    is_hold_phase || has_request_id
}

/// Whether a fence instance's `HeldUnits` matches its phase and hold provenance.
#[cfg_attr(verus_keep_ghost, verus_spec(sound =>
    ensures
        (held_kind is Units) ==> (sound == is_hold_phase),
        (held_kind is All) ==> (sound == (!is_hold_phase && !is_of_hold)),
        (held_kind is AllFor) ==> (sound == (!is_hold_phase && is_of_hold && units_nonempty)),
))]
pub fn instance_units_sound(
    held_kind: HeldUnitsKind,
    is_hold_phase: bool,
    is_of_hold: bool,
    units_nonempty: bool,
) -> bool {
    match held_kind {
        HeldUnitsKind::Units => is_hold_phase,
        HeldUnitsKind::All => !is_hold_phase && !is_of_hold,
        HeldUnitsKind::AllFor => !is_hold_phase && is_of_hold && units_nonempty,
    }
}

/// Whether a hold queue entry matches a given `(issuer, request)` create waiter.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (same_issuer && is_create_party && same_request),
))]
pub fn waiter_create_matches(
    same_issuer: bool,
    is_create_party: bool,
    same_request: bool,
) -> bool {
    same_issuer && is_create_party && same_request
}

/// Whether a hold queue entry matches a given `issuer`'s restore party.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (same_issuer && is_restore_party),
))]
pub fn waiter_restore_matches(same_issuer: bool, is_restore_party: bool) -> bool {
    same_issuer && is_restore_party
}

/// Advances the CAS retry budget after a slot conflict. Settlement retries without bound;
/// admission decrements `remaining_budget` and reports `Contended` once exhausted.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        !is_admission ==> (action is RetryUnlimited),
        (is_admission && remaining_budget <= 1) ==> (action is Contended),
        (is_admission && remaining_budget > 1) ==> (action matches CasRetryAction::RetryRemaining(next) && next == remaining_budget - 1),
))]
pub fn cas_conflict_step(is_admission: bool, remaining_budget: usize) -> CasRetryAction {
    if !is_admission {
        CasRetryAction::RetryUnlimited
    } else if remaining_budget <= 1 {
        CasRetryAction::Contended
    } else {
        CasRetryAction::RetryRemaining(remaining_budget - 1)
    }
}

/// Whether an `Ended { last }` stream lease settles an instance at keeper cut `through`.
#[cfg_attr(verus_keep_ghost, verus_spec(settled =>
    ensures
        settled == (through >= last),
))]
pub fn lease_ended_settles(through: u64, last: u64) -> bool {
    through >= last
}

/// Selects the slot edit for `ForkFence::take_restore_party` from queue membership and queue progress.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        !queued ==> (action is PushAndWrite),
        (queued && progressed) ==> (action is Write),
        (queued && !progressed) ==> (action is Keep),
))]
pub fn restore_party_edit_action(queued: bool, progressed: bool) -> RestoreEditAction {
    if !queued {
        RestoreEditAction::PushAndWrite
    } else if progressed {
        RestoreEditAction::Write
    } else {
        RestoreEditAction::Keep
    }
}

/// Selects the slot edit when `open_hold` is blocked by another waiter at the head of `fence_queue`.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        !queued ==> (action is PushAndWrite),
        (queued && changed) ==> (action is WriteOnly),
        (queued && !changed) ==> (action is KeepOnly),
))]
pub fn queue_head_busy_action(queued: bool, changed: bool) -> QueueBusyAction {
    if !queued {
        QueueBusyAction::PushAndWrite
    } else if changed {
        QueueBusyAction::WriteOnly
    } else {
        QueueBusyAction::KeepOnly
    }
}

/// Decides how `ForkFence::advance` transitions a standing instance.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        !found ==> (action is NotFound),
        (found && already_target) ==> (action is AlreadyTarget),
        (found && !already_target && !from_admits) ==> (action is Disallowed),
        (found && !already_target && from_admits) ==> (action is Transition),
))]
pub fn advance_phase_action(
    found: bool,
    already_target: bool,
    from_admits: bool,
) -> AdvancePhaseAction {
    if !found {
        AdvancePhaseAction::NotFound
    } else if already_target {
        AdvancePhaseAction::AlreadyTarget
    } else if !from_admits {
        AdvancePhaseAction::Disallowed
    } else {
        AdvancePhaseAction::Transition
    }
}

/// Whether a retain pass over slot instances or queue waiters changed the collection and needs a CAS write.
#[cfg_attr(verus_keep_ghost, verus_spec(write =>
    ensures
        write == (before_len != after_len),
))]
pub fn slot_retain_changed(before_len: usize, after_len: usize) -> bool {
    before_len != after_len
}

/// Whether a standing publication instance of `issuer` is covered by settled ledger mark `through`.
#[cfg_attr(verus_keep_ghost, verus_spec(covered =>
    ensures
        covered == (issuer_matches && is_publishing && mark <= through),
))]
pub fn publication_mark_settled(
    issuer_matches: bool,
    is_publishing: bool,
    mark: u64,
    through: u64,
) -> bool {
    issuer_matches && is_publishing && mark <= through
}

/// Whether a member's `Gating` union permits all writes without fencing.
#[cfg_attr(verus_keep_ghost, verus_spec(open =>
    ensures
        open == (!all && units_empty),
))]
pub fn gating_is_open(all: bool, units_empty: bool) -> bool {
    !all && units_empty
}

/// Only groups without a gated frame can bypass the lease.
#[cfg_attr(verus_keep_ghost, verus_spec(exempt =>
    ensures exempt <==> count == 0,
))]
pub(super) fn group_exempt(count: usize) -> bool {
    count == 0
}

/// A publication or an unbound erase needs no set lookup.
#[cfg_attr(verus_keep_ghost, verus_spec(hit =>
    requires
        !all && !touches_all ==> call_requires(written, ()),
        !all && !touches_all && call_ensures(written, (), false) ==> call_requires(masked, ()),
    ensures
        all || touches_all ==> hit,
        !hit ==> call_ensures(written, (), false) && call_ensures(masked, (), false),
        hit && !all && !touches_all ==> call_ensures(written, (), true)
            || (call_ensures(written, (), false) && call_ensures(masked, (), true)),
))]
pub(super) fn meets_fence<W: FnOnce() -> bool, M: FnOnce() -> bool>(
    all: bool, touches_all: bool, written: W, masked: M,
) -> bool {
    all || touches_all || written() || masked()
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum GroupGate { Admit, HoldGated, ErasureFenced }

/// A matching commit takes priority over every other refusal, regardless of frame order.
#[cfg_attr(verus_keep_ghost, verus_spec(verdict =>
    requires
        !unrestricted ==> call_requires(commit, ()),
        !unrestricted && call_ensures(commit, (), false) ==> call_requires(other, ()),
    ensures
        unrestricted ==> verdict is Admit,
        !unrestricted && verdict is Admit ==> call_ensures(commit, (), false) && call_ensures(other, (), false),
        verdict is HoldGated ==> !unrestricted && call_ensures(commit, (), true),
        verdict is ErasureFenced ==> !unrestricted && call_ensures(commit, (), false) && call_ensures(other, (), true),
))]
pub(super) fn gate_group<C: FnOnce() -> bool, O: FnOnce() -> bool>(
    unrestricted: bool, commit: C, other: O,
) -> GroupGate {
    if unrestricted {
        GroupGate::Admit
    } else if commit() {
        GroupGate::HoldGated
    } else if other() {
        GroupGate::ErasureFenced
    } else {
        GroupGate::Admit
    }
}

/// Whether retiring a family fence slot is blocked by a standing instance or queued waiter.
#[cfg_attr(verus_keep_ghost, verus_spec(blocked =>
    ensures
        blocked == (slot_present && (instances_nonempty || queue_nonempty)),
))]
pub fn slot_retire_blocked(
    slot_present: bool,
    instances_nonempty: bool,
    queue_nonempty: bool,
) -> bool {
    slot_present && (instances_nonempty || queue_nonempty)
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) enum SlotEdit<T> {
    Keep(T),
    Write(T),
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy)]
pub(super) enum QueueTurn { Wait, Observe, Expire }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Observe <==> !claimed && deadline is None,
        out is Expire <==> !claimed && (deadline matches Some(d) && now >= d),
        out is Wait <==> claimed || (deadline matches Some(d) && now < d),
))]
pub(super) fn queue_turn(claimed: bool, deadline: Option<i64>, now: i64) -> QueueTurn {
    if claimed { return QueueTurn::Wait; }
    match deadline {
        None => QueueTurn::Observe,
        Some(d) => if now >= d { QueueTurn::Expire } else { QueueTurn::Wait },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if known { prior } else { generation },
))]
pub(crate) fn stamp_added(known: bool, prior: u64, generation: u64) -> u64 {
    if known { prior } else { generation }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> issuer && request,
))]
pub(crate) fn same_hold(issuer: bool, request: bool) -> bool {
    issuer && request
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (timed matches Some(v) && v != current),
))]
pub(crate) fn overtaken(timed: Option<u64>, current: u64) -> bool {
    match timed { Some(version) => version != current, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is PushAndWrite <==> foreign && !queued,
        out is WriteOnly <==> (!foreign || queued) && superseded,
        out is KeepOnly <==> (!foreign || queued) && !superseded,
))]
pub(super) fn standing_action(foreign: bool, queued: bool, superseded: bool) -> QueueBusyAction {
    queue_head_busy_action(!foreign || queued, superseded)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if allowed && !same { SlotEdit::Write(true) } else { SlotEdit::Keep(allowed) },
))]
pub(super) fn ticket_edit(allowed: bool, same: bool) -> SlotEdit<bool> {
    if allowed && !same { SlotEdit::Write(true) } else { SlotEdit::Keep(allowed) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> issuer && phase,
))]
pub(crate) fn publication_matches(issuer: bool, phase: bool) -> bool {
    issuer && phase
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if already { SlotEdit::Keep(true) } else if admits { SlotEdit::Write(true) } else { SlotEdit::Keep(false) },
))]
pub(super) fn phase_edit(already: bool, admits: bool) -> SlotEdit<bool> {
    match advance_phase_action(true, already, admits) {
        AdvancePhaseAction::AlreadyTarget => SlotEdit::Keep(true),
        AdvancePhaseAction::Transition => SlotEdit::Write(true),
        AdvancePhaseAction::NotFound | AdvancePhaseAction::Disallowed => SlotEdit::Keep(false),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !hold || recorded,
))]
pub(crate) fn release_slot(hold: bool, recorded: bool) -> bool {
    !hold || recorded
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (counts matches Some((instances, waiters)) && (instances != 0 || waiters != 0)),
))]
pub(crate) fn slot_busy(counts: Option<(usize, usize)>) -> bool {
    match counts {
        None => false,
        Some((instances, waiters)) => slot_retire_blocked(true, instances != 0, waiters != 0),
    }
}
