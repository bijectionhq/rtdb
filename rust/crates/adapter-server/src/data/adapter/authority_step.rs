//! What a data call may ask beyond the right that bound it: every place, a guard over every place, a table's layout, a change,
//! and the swap of a fence lineage.
//!
//! The Verus area `place_authority` proves over these functions that a caller without the writer epoch reads every place
//! only when it may read every row, and guards every place only when it may also write and span.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the principal of a call holds on its database.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Held {
    pub(super) reads: bool,
    pub(super) writes: bool,
    pub(super) spans: bool,
    pub(super) hands_off: bool,
    /// No label hides a row from the principal.
    pub(super) every_row: bool,
}

/// Whether a call may read every place. `at_epoch` says that it names a writer epoch, which the delivery check confirms.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (at_epoch || (held.reads && held.every_row))))]
pub(super) fn reads_every_place(at_epoch: bool, held: Held) -> bool {
    at_epoch || (held.reads && held.every_row)
}

/// A speculative read checks credentials only. A bound page must use its own capture tick.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ReadScope<S> {
    Reader,
    Bound,
    Captured(S),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Reader <==> speculative,
    out is Bound <==> !speculative && snapshot is None,
    out is Captured <==> !speculative && snapshot is Some,
    out matches ReadScope::Captured(at) ==> snapshot == Some(at),
))]
pub(super) fn read_scope<S>(speculative: bool, snapshot: Option<S>) -> ReadScope<S> {
    if speculative { return ReadScope::Reader; }
    match snapshot {
        None => ReadScope::Bound,
        Some(at) => ReadScope::Captured(at),
    }
}

/// A revoked scope masks even a structural refusal. Otherwise the read survives unchanged.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match scope {
    Ok(_) => out == Ok::<T, E>(value),
    Err(refusal) => out == Err::<T, E>(refusal),
}))]
pub(super) fn after_scope<T, E>(value: T, scope: Result<(), E>) -> Result<T, E> {
    match scope {
        Ok(()) => Ok(value),
        Err(refusal) => Err(refusal),
    }
}

/// A refusal of access cannot disclose how much work ran before it was refused.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum WorkRefusal {
    Unauthorized,
    Protected,
    Other,
}

/// Only a non-sensitive refusal with the original capture may proceed to the release checks.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> basis is Some && work is Some && refusal == Some(WorkRefusal::Other),
    out matches Some((snapshot, report)) ==> basis == Some(snapshot) && work == Some(report),
))]
pub(super) fn refusal_work<B, W>(
    basis: Option<B>, work: Option<W>, refusal: Option<WorkRefusal>,
) -> Option<(B, W)> {
    match (basis, work, refusal) {
        (Some(snapshot), Some(report), Some(WorkRefusal::Other)) => Some((snapshot, report)),
        _ => None,
    }
}

/// How a Submit guards the places that it read.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Guard {
    /// The writer epoch or a stated place admits the guard.
    Plain,
    Spanned,
    Refused,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Plain == (!every || at_epoch),
        out is Spanned == (every && !at_epoch && held.writes && held.spans && held.reads && held.every_row),
))]
pub(super) fn guard(every: bool, at_epoch: bool, held: Held) -> Guard {
    if !every || at_epoch {
        Guard::Plain
    } else if held.writes && held.spans && reads_every_place(false, held) {
        Guard::Spanned
    } else {
        Guard::Refused
    }
}

/// A fresh reservation requires the same writer support as exercising an existing ticket.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !ticket && !reserve))]
pub(super) fn requires_turn(ticket: bool, reserve: bool) -> bool {
    ticket || reserve
}

/// Whether a call may describe a table.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (held.hands_off || (at_epoch && held.writes))))]
pub(super) fn describes(at_epoch: bool, held: Held) -> bool {
    held.hands_off || (at_epoch && held.writes)
}

/// Whether a renewed credential takes the place of the one before it: it names the same epoch and the same caller, and it
/// neither gains nor loses the right to read every place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same_epoch && same_caller && read_every == reads_every)))]
pub(super) fn renews(same_epoch: bool, same_caller: bool, read_every: bool, reads_every: bool) -> bool {
    same_epoch && same_caller && read_every == reads_every
}

/// Permits one change under a verb that the verb table calls a change. Only [`change`] makes one.
pub(crate) struct Change {
    _sealed: (),
}

/// The effect of a lost call follows from the verb table, so a change under a verb that reads could be lost and still answer
/// NOT_APPLIED.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Some == changes))]
pub(super) fn change(changes: bool) -> Option<Change> {
    if changes { Some(Change { _sealed: () }) } else { None }
}

/// Permits one swap of a fence lineage. Only [`lineage_swap`] makes one.
pub(crate) struct LineageSwap {
    _sealed: (),
}

/// A swap seals the ledger before it, which holds back the writes of others, so its caller writes every label.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Some == writes_every_label))]
pub(super) fn lineage_swap(_change: Change, writes_every_label: bool) -> Option<LineageSwap> {
    if writes_every_label { Some(LineageSwap { _sealed: () }) } else { None }
}

/// Whether a submission may be decided. One that only erases needs no Write, as the right to erase admitted it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (writes || erases_only)))]
pub(super) fn submits(writes: bool, erases_only: bool) -> bool {
    writes || erases_only
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct MissingActor;

/// Only fences and owner counters bind an actor. A missing identity cannot be synthesized.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Err <==> required && actor is None,
    out == Ok(None) <==> !required,
    required && actor is Some ==> out == Ok(actor),
))]
pub(super) fn submit_actor<A>(required: bool, actor: Option<A>) -> Result<Option<A>, MissingActor> {
    if !required { return Ok(None); }
    match actor {
        Some(identity) => Ok(Some(identity)),
        None => Err(MissingActor),
    }
}

/// Ordering honors a requested epoch. Serving authority always names the writer answering now.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    requested matches Some(epoch) ==> out.0 == epoch,
    requested is None ==> out.0 == serving,
    out.1 == Some(serving) <==> basis || requested is Some,
    out.1 is None <==> !basis && requested is None,
))]
pub(super) fn submission_epochs(requested: Option<u64>, serving: u64, basis: bool) -> (u64, Option<u64>) {
    match requested {
        Some(epoch) => (epoch, Some(serving)),
        None => (serving, if basis { Some(serving) } else { None }),
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum SubmitFailure {
    RecoverErase,
    Unsettled,
    Refusal,
}

/// A late erase first needs its recorded receipt. An unexamined key cannot be refused definitively.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is RecoverErase <==> late,
    out is Unsettled <==> !late && unknown,
    out is Refusal <==> !late && !unknown,
))]
pub(super) fn submit_failure(late: bool, unknown: bool) -> SubmitFailure {
    if late { return SubmitFailure::RecoverErase; }
    if unknown { return SubmitFailure::Unsettled; }
    SubmitFailure::Refusal
}

/// The client gave a tag to record beside its grant, and the caller has no grant to record.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct TagWithoutGrant;

/// The grant and the client's tag that a write records. A tag is recorded beside a grant or refused, never dropped.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match (grant, tag) {
        (Some(grant), tag) => out == Ok::<Option<(G, Option<T>)>, TagWithoutGrant>(Some((grant, tag))),
        (None, Some(_)) => out is Err,
        (None, None) => out == Ok::<Option<(G, Option<T>)>, TagWithoutGrant>(None),
    },
))]
pub(super) fn attributed<G, T>(grant: Option<G>, tag: Option<T>) -> Result<Option<(G, Option<T>)>, TagWithoutGrant> {
    match (grant, tag) {
        (Some(grant), tag) => Ok(Some((grant, tag))),
        (None, Some(_)) => Err(TagWithoutGrant),
        (None, None) => Ok(None),
    }
}
