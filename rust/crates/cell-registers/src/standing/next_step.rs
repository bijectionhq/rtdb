//! What an event may change in the standing that it finds.
//!
//! `super::Standing::step` builds the next standing from these answers, and `lawful_step` judges what it built.
//! `verification/verus/w28_c16_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use super::lawful_step::Act;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the selection of a Resume may be sealed over the suspension that it names.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Selection {
    Admitted,
    /// It holds another seal than the one kept with the suspension.
    OtherSeal,
    /// Its positions, versions and epochs do not follow each other.
    Unordered,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The acts that a selected Resume does not refuse before its own state is read.
pub open spec fn passes(act: Act) -> bool {
    act is CompleteResume || act is RecordQuarantine || act is QuarantineUnseatedResume || act is WithdrawResume || act is Move
}

/// How far a quarantined log is verified once it is verified `through`.
pub open spec fn verified(held: Option<u64>, through: u64) -> u64 {
    match held { Some(at) => if at < through { through } else { at }, None => through }
}

}

/// Whether `act` is judged by its own rule while a Resume is selected. Every other act is busy.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> passes(act)))]
pub(super) fn passes_resume(act: Act) -> bool {
    matches!(act, Act::CompleteResume | Act::RecordQuarantine | Act::QuarantineUnseatedResume | Act::WithdrawResume | Act::Move)
}

/// The act that refuses a pool move for good: over the fence that it `names`, or else under a quarantine.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures names ==> out is TakeBack, !names ==> out is RetireMove,
))]
pub(super) fn retiring_act(names: bool) -> Act {
    if names { Act::TakeBack } else { Act::RetireMove }
}

/// The time in the retry key of the order that began a suspension. The key of Control has none, whatever its bytes are.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures by_control ==> out is None, !by_control ==> out == issued,
))]
pub(super) fn order_time(by_control: bool, issued: Option<i64>) -> Option<i64> {
    if by_control { None } else { issued }
}

/// Whether the suspension that takes over from a withdrawn Resume is one of the same database.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held == named))]
pub(super) fn same_database(held: u128, named: u128) -> bool {
    held == named
}

/// A selection is refused for its seal first, and then for its order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Admitted <==> same_seal && ordered,
        out is OtherSeal <==> !same_seal,
))]
pub(super) fn selection(same_seal: bool, ordered: bool) -> Selection {
    if !same_seal {
        Selection::OtherSeal
    } else if ordered {
        Selection::Admitted
    } else {
        Selection::Unordered
    }
}

/// How far the log is verified now. An earlier answer never takes a later one back.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == verified(held, through)))]
pub(super) fn verified_through(held: Option<u64>, through: u64) -> u64 {
    match held {
        Some(at) => if at < through { through } else { at },
        None => through,
    }
}

/// Whether two suspended standings show one suspension: one order, one fence and one seal of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_order && same_fence && same_seal))]
pub(super) fn one_suspension(same_order: bool, same_fence: bool, same_seal: bool) -> bool {
    same_order && same_fence && same_seal
}

/// The event payloads are opaque to dispatch. Each one passes to exactly one handler.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Event<I, C, F, H, S, Q, M, D> {
    /// Begin suspending after draining wider commits under the turn.
    BeginSuspend { identity: I, cut: C },
    /// Complete parking the database into `Suspended` (no idle seat), with the exact seal of its fence.
    CompleteSuspend { identity: I, cut: C, fence_sealed: Option<F> },
    /// Transient erase-only act while `Suspended`, gated by mandatory `expected_head` CAS.
    EraseWhileSuspended {
        expected_head: H,
        next_cut: C,
        writer_epoch: u64,
        non_erase_at: Option<u64>,
    },
    /// Restorable-floor raise while `Live` (admitted while `Suspended`, advancing `head_version`).
    RaiseFloor { next_head_version: u64 },
    /// Pool move of a `Live` database (admitted while `Suspended`, preserving the suspension identity).
    PoolMove { next_head_version: u64 },
    /// Resume a `Suspended` database, gated by mandatory `expected_head` CAS.
    BeginResume { expected_head: H, retire_through: u64, selected: S },
    /// Finish resuming once a successor writer epoch above `retired_through` is seated.
    CompleteResume { successor_epoch: u64, completion_version: u64 },
    /// Record writer equivocation quarantine (withdraws writer; blocks terminal seal). It retires the seat of a Resume
    /// that has not completed: the register refuses every seal while a Resume is selected, so a mark that kept it
    /// could be neither dropped nor, without a corroborated held batch, cleared.
    RecordQuarantine(Q),
    /// Show the head of a restore in place of the head that `replaced_epoch` wrote. A suspension ends with the history it
    /// fixed, so it retires that epoch as a resume does.
    Restore { replaced_epoch: u64 },
    /// Quarantine a Resume whose successor has not seated, retaining the parked suspension.
    QuarantineUnseatedResume { mark: Q, next_head_version: u64 },
    /// Give the parked suspension back from a Resume that seated no writer and cannot be finished. The caller compares the
    /// parked head that the selection stands on, so a writer that is seated at the same time wins or loses to it.
    /// A Suspend that ordered this under a name of its own takes the suspension over, so the withdrawn order, which names the old
    /// one, lifts nothing when it comes again.
    WithdrawResume { next_head_version: u64, taken_over_by: Option<I> },
    /// Advance the verified recovery bound.
    VerifyQuarantine { verified_through: u64 },
    /// Operator-admitted clearance of quarantine.
    ClearQuarantine,
    /// Refuse the pool move `id` for good (`lawful_step::retires`): under a quarantine, or over the fence of that
    /// very move, which `fenced` names. Elsewhere the move can still be made.
    RetireMove { id: M, fenced: Option<M> },
    /// Seal a terminal decision (`End{Terminal}` / `Dropped` / `Moved` / `Lost`).
    End(D),
}

pub(super) enum Parking<I, C, F, H> {
    BeginSuspend { identity: I, cut: C },
    CompleteSuspend { identity: I, cut: C, fence_sealed: Option<F> },
    EraseWhileSuspended { expected_head: H, next_cut: C, writer_epoch: u64, non_erase_at: Option<u64> },
    Move { next_head_version: u64 },
    Restore { replaced_epoch: u64 },
}

pub(super) enum Resumption<I, H, S> {
    BeginResume { expected_head: H, retire_through: u64, selected: S },
    CompleteResume { successor_epoch: u64, completion_version: u64 },
    WithdrawResume { next_head_version: u64, taken_over_by: Option<I> },
}

pub(super) enum Marking<Q> {
    RecordQuarantine(Q),
    QuarantineUnseatedResume { mark: Q, next_head_version: u64 },
    VerifyQuarantine { verified_through: u64 },
    ClearQuarantine,
}

pub(super) enum Change<I, C, F, H, S, Q, M, D> {
    Park(Parking<I, C, F, H>),
    Resume(Resumption<I, H, S>),
    Mark(Marking<Q>),
    RetireMove { id: M, fenced: Option<M> },
    End(D),
}

/// The action checked against the old and new standings must describe the very same change.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match event {
        Event::BeginSuspend { identity, cut } =>
            (Act::BeginSuspend, Change::Park(Parking::BeginSuspend { identity, cut })),
        Event::CompleteSuspend { identity, cut, fence_sealed } =>
            (Act::CompleteSuspend, Change::Park(Parking::CompleteSuspend { identity, cut, fence_sealed })),
        Event::EraseWhileSuspended { expected_head, next_cut, writer_epoch, non_erase_at } =>
            (Act::Erase, Change::Park(Parking::EraseWhileSuspended { expected_head, next_cut, writer_epoch, non_erase_at })),
        Event::RaiseFloor { next_head_version } =>
            (Act::Move, Change::Park(Parking::Move { next_head_version })),
        Event::PoolMove { next_head_version } =>
            (Act::Move, Change::Park(Parking::Move { next_head_version })),
        Event::Restore { replaced_epoch } =>
            (Act::Restore, Change::Park(Parking::Restore { replaced_epoch })),
        Event::BeginResume { expected_head, retire_through, selected } =>
            (Act::BeginResume, Change::Resume(Resumption::BeginResume { expected_head, retire_through, selected })),
        Event::CompleteResume { successor_epoch, completion_version } =>
            (Act::CompleteResume, Change::Resume(Resumption::CompleteResume { successor_epoch, completion_version })),
        Event::WithdrawResume { next_head_version, taken_over_by } =>
            (Act::WithdrawResume, Change::Resume(Resumption::WithdrawResume { next_head_version, taken_over_by })),
        Event::RecordQuarantine(mark) =>
            (Act::RecordQuarantine, Change::Mark(Marking::RecordQuarantine(mark))),
        Event::QuarantineUnseatedResume { mark, next_head_version } =>
            (Act::QuarantineUnseatedResume, Change::Mark(Marking::QuarantineUnseatedResume { mark, next_head_version })),
        Event::VerifyQuarantine { verified_through } =>
            (Act::VerifyQuarantine, Change::Mark(Marking::VerifyQuarantine { verified_through })),
        Event::ClearQuarantine =>
            (Act::ClearQuarantine, Change::Mark(Marking::ClearQuarantine)),
        Event::RetireMove { id, fenced } =>
            (if fenced is Some { Act::TakeBack } else { Act::RetireMove }, Change::RetireMove { id, fenced }),
        Event::End(decision) =>
            (Act::End, Change::End(decision)),
    },
))]
pub(super) fn dispatch<I, C, F, H, S, Q, M, D>(
    event: Event<I, C, F, H, S, Q, M, D>,
) -> (Act, Change<I, C, F, H, S, Q, M, D>) {
    match event {
        Event::BeginSuspend { identity, cut } =>
            (Act::BeginSuspend, Change::Park(Parking::BeginSuspend { identity, cut })),
        Event::CompleteSuspend { identity, cut, fence_sealed } =>
            (Act::CompleteSuspend, Change::Park(Parking::CompleteSuspend { identity, cut, fence_sealed })),
        Event::EraseWhileSuspended { expected_head, next_cut, writer_epoch, non_erase_at } =>
            (Act::Erase, Change::Park(Parking::EraseWhileSuspended { expected_head, next_cut, writer_epoch, non_erase_at })),
        Event::RaiseFloor { next_head_version } | Event::PoolMove { next_head_version } =>
            (Act::Move, Change::Park(Parking::Move { next_head_version })),
        Event::Restore { replaced_epoch } =>
            (Act::Restore, Change::Park(Parking::Restore { replaced_epoch })),
        Event::BeginResume { expected_head, retire_through, selected } =>
            (Act::BeginResume, Change::Resume(Resumption::BeginResume { expected_head, retire_through, selected })),
        Event::CompleteResume { successor_epoch, completion_version } =>
            (Act::CompleteResume, Change::Resume(Resumption::CompleteResume { successor_epoch, completion_version })),
        Event::WithdrawResume { next_head_version, taken_over_by } =>
            (Act::WithdrawResume, Change::Resume(Resumption::WithdrawResume { next_head_version, taken_over_by })),
        Event::RecordQuarantine(mark) =>
            (Act::RecordQuarantine, Change::Mark(Marking::RecordQuarantine(mark))),
        Event::QuarantineUnseatedResume { mark, next_head_version } =>
            (Act::QuarantineUnseatedResume, Change::Mark(Marking::QuarantineUnseatedResume { mark, next_head_version })),
        Event::VerifyQuarantine { verified_through } =>
            (Act::VerifyQuarantine, Change::Mark(Marking::VerifyQuarantine { verified_through })),
        Event::ClearQuarantine =>
            (Act::ClearQuarantine, Change::Mark(Marking::ClearQuarantine)),
        Event::RetireMove { id, fenced } =>
            (retiring_act(fenced.is_some()), Change::RetireMove { id, fenced }),
        Event::End(decision) =>
            (Act::End, Change::End(decision)),
    }
}

pub(super) enum Fence { Install, Keep, Refuse }

/// Repeating a completed order keeps its original fence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Install <==> same && pending,
    out is Keep <==> same && !pending,
    out is Refuse <==> !same,
))]
pub(super) fn finish_suspend(pending: bool, same: bool) -> Fence {
    if !same { Fence::Refuse } else if pending { Fence::Install } else { Fence::Keep }
}

/// The first quarantine preserves the evidence and any verification progress on subsequent reports.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match existing { Some(held) => held, None => reported }))]
pub(super) fn first_mark<Q>(existing: Option<Q>, reported: Q) -> Q {
    match existing { Some(held) => held, None => reported }
}

/// Whether the writer that opened at `successor` completes a Resume whose successor opens at `from` or later.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> from <= successor))]
pub(super) fn completes(successor: u64, from: u64) -> bool { from <= successor }

/// A suspension receipt starts at an actual log record.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> first > 0))]
pub(super) fn receipt_start(first: u64) -> bool {
    first != 0
}

/// A valid commit proof is usable only at the requested fence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> through == fence))]
pub(super) fn proves_fence(through: u64, fence: u64) -> bool {
    through == fence
}
