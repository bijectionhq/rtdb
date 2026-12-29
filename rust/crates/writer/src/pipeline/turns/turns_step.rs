//! Which history a conflict or a ticket belongs to, and whose turns a writer judges. Verus area `w20_c08_steps`.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The history that a deciding conflict was decided in.
pub enum ConflictOrigin<S> {
    /// One that this database went on with.
    Succeeded(S),
    /// None that this database knows.
    Unknown,
    Here,
}

/// What becomes of the ticket of a request.
pub enum TicketCheck<T> {
    Absent,
    Disabled,
    Judge(T),
}

/// Only a local ticket can name a sequence that this head's restore fenced.
pub(crate) enum TicketHistory<S, M> {
    Local(Option<(u64, M)>),
    Foreign(Option<S>),
}

/// An unfenced ticket still has to pass the reservation book's admission checks.
pub(crate) enum TicketStatus<S, M> {
    Unfenced,
    Succeeded(S),
    Restored(M),
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn origin<S>(same_database: bool, succession: Option<S>, predecessor: u64, position: u64) -> ConflictOrigin<S> {
    if !same_database {
        match succession { Some(succession) => ConflictOrigin::Succeeded(succession), None => ConflictOrigin::Unknown }
    } else if predecessor > position {
        ConflictOrigin::Unknown
    } else {
        ConflictOrigin::Here
    }
}

pub open spec fn check<T>(ticket: Option<T>, disabled: bool) -> TicketCheck<T> {
    match ticket {
        None => TicketCheck::Absent,
        Some(ticket) => if disabled { TicketCheck::Disabled } else { TicketCheck::Judge(ticket) },
    }
}

pub open spec fn both<T, P>(turn: Option<T>, submitter: Option<P>) -> Option<(T, P)> {
    match (turn, submitter) {
        (Some(turn), Some(submitter)) => Some((turn, submitter)),
        _ => None,
    }
}

pub(crate) open spec fn status_of<S, M>(history: TicketHistory<S, M>, sequence: u64) -> TicketStatus<S, M> {
    match history {
        TicketHistory::Local(Some((at, mark))) => if at < sequence {
            TicketStatus::Unfenced
        } else {
            TicketStatus::Restored(mark)
        },
        TicketHistory::Foreign(Some(succession)) => TicketStatus::Succeeded(succession),
        TicketHistory::Local(None) | TicketHistory::Foreign(None) => TicketStatus::Unfenced,
    }
}

}

/// A restore fences the marker itself, and a succession identifies the predecessor at every sequence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == status_of(history, sequence),
))]
pub(crate) fn ticket_status<S, M>(history: TicketHistory<S, M>, sequence: u64) -> TicketStatus<S, M> {
    match history {
        TicketHistory::Local(Some((at, mark))) if sequence <= at => TicketStatus::Restored(mark),
        TicketHistory::Local(_) => TicketStatus::Unfenced,
        TicketHistory::Foreign(Some(succession)) => TicketStatus::Succeeded(succession),
        TicketHistory::Foreign(None) => TicketStatus::Unfenced,
    }
}

/// The history of a conflict that was decided at `predecessor`. No position above the head was decided in this one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == origin(same_database, succession, predecessor, position),
))]
pub(crate) fn conflict_origin<S>(same_database: bool, succession: Option<S>, predecessor: u64, position: u64) -> ConflictOrigin<S> {
    if same_database {
        return if predecessor > position { ConflictOrigin::Unknown } else { ConflictOrigin::Here };
    }
    match succession {
        Some(succession) => ConflictOrigin::Succeeded(succession),
        None => ConflictOrigin::Unknown,
    }
}

/// Whether a restore ended the incarnation that a conflict names or was decided in.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (named < current || decided < current),
))]
pub(crate) fn ended_by_restore(named: u64, decided: u64, current: u64) -> bool {
    named < current || decided < current
}

/// Whether the history that a conflict was decided on is no longer kept.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> predecessor < floor,
))]
pub(crate) fn below_floor(predecessor: u64, floor: u64) -> bool {
    predecessor < floor
}

/// A fixed policy without limits disables turns. A controlled one is read before each grant.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (fixed && !limited),
))]
pub(crate) fn disables_turns(fixed: bool, limited: bool) -> bool {
    fixed && !limited
}

/// The turn that a request asks to be judged by, with its submitter.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == both(turn, submitter),
))]
pub(crate) fn submitted_turn<T, P>(turn: Option<T>, submitter: Option<P>) -> Option<(T, P)> {
    match (turn, submitter) {
        (Some(turn), Some(submitter)) => Some((turn, submitter)),
        _ => None,
    }
}

/// A request without a ticket passes, also where turns are disabled.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == check(ticket, disabled),
))]
pub(crate) fn ticket_check<T>(ticket: Option<T>, disabled: bool) -> TicketCheck<T> {
    match ticket {
        None => TicketCheck::Absent,
        Some(ticket) => if disabled { TicketCheck::Disabled } else { TicketCheck::Judge(ticket) },
    }
}

/// Whether a head stores a turn, by the first one that it lists.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> first is Some,
))]
pub(crate) fn stores_turn<T>(first: Option<T>) -> bool {
    first.is_some()
}

/// Whether the keepers are asked for their time: only a seated writer has keepers, and only a stored turn needs it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (stores_one && seated),
))]
pub(crate) fn asks_keepers(stores_one: bool, seated: bool) -> bool {
    stores_one && seated
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (named == current && predecessor == current),
))]
pub(super) fn current_conflict(named: u64, predecessor: u64, current: u64) -> bool {
    named == current && predecessor == current
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (count > 0 && leaves),
))]
pub(super) fn report_lapses(count: usize, leaves: bool) -> bool {
    leaves && count != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out > 0, out == (if capacity == 0 { 1usize } else { capacity }),
))]
pub(super) fn lapse_group(capacity: usize) -> usize {
    if capacity == 0 { 1 } else { capacity }
}
