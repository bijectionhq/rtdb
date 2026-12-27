//! What an edit, a firing and a restore do with one deadline slot of a row.
//!
//! An event is named by its id as a number. Zero is the nil id, which names no event.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One slot: its event, the instant it was armed for, and the instant it fired at, if it did and nobody consumed that yet.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Shown {
    pub event: u128,
    pub at: i64,
    pub fired: Option<i64>,
}

/// How a slot came to its event.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Origin {
    Write,
    /// The restore at `marker` gave another id to the event that a write armed as `arming`.
    Restore { arming: u128, marker: u64 },
    /// A change that a declared interest selects.
    Interest,
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Asked {
    Set { at: i64 },
    Move { event: u128, at: i64 },
    Cancel { event: u128 },
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Refusal {
    InvalidRole,
    InvalidTime,
    Limit,
    StaleEvent,
}

/// What stands in the slot of an interest once a caller ended its event.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum InterestEnd {
    Quiet,
    /// It is armed for a change that the ended event did not cover.
    Again,
}

/// What a restore does with an arming of its cut.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Restored {
    /// The slot that outlived the restore stays.
    Survives,
    /// It is armed as at the cut.
    AsArmed,
    /// It is armed under an id that nobody has seen.
    Again,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: history_slot = RTDB.Core.History.Slot.editable
pub(super) open spec fn editable(at: Option<i64>, vacant: bool, full: bool) -> bool {
    match at { None => true, Some(time) => time >= 0 && !(vacant && full) }
}

// lean-link: history_slot = RTDB.Core.History.Slot.fresh
pub(super) open spec fn fresh(event: u128, current: Option<u128>) -> bool {
    event != 0 && current != Some(event)
}

// lean-link: history_slot = RTDB.Core.History.Slot.due
pub(super) open spec fn due(held: u128, at: i64, fired: Option<i64>, event: u128, now: i64) -> bool {
    held == event && fired is None && at <= now
}

// lean-link: history_slot = RTDB.Core.History.Slot.rearm
pub(super) open spec fn rearm(current: Option<u128>, event: u128, again: bool) -> bool {
    current == Some(event) && again
}

// lean-link: history_slot = RTDB.Core.History.Slot.from_cut
pub(super) open spec fn from_cut(arming: u128, marker: u64, event: u128, cap: u64) -> bool {
    arming == event && marker <= cap
}

// lean-link: history_slot = RTDB.Core.History.Slot.retained
pub(super) open spec fn retained(fired: Option<i64>, cap: i64) -> bool {
    match fired { None => true, Some(time) => time <= cap }
}

// lean-link: history_slot = RTDB.Core.History.Slot.reuse
pub(super) open spec fn reuse(at: i64, fired: bool, now: i64) -> bool {
    now < at && !fired
}

/// The event that the edit names is the one in the slot. An event that is gone can still be cancelled.
pub(super) open spec fn names_current(asked: Asked, current: Option<u128>) -> bool {
    match asked {
        Asked::Set { .. } => true,
        Asked::Move { event, .. } => current == Some(event),
        Asked::Cancel { event } => current is None || current == Some(event),
    }
}

pub(super) open spec fn asked_time(asked: Asked) -> Option<i64> {
    match asked {
        Asked::Set { at } | Asked::Move { at, .. } => Some(at),
        Asked::Cancel { .. } => None,
    }
}

/// The slot fired, and no later than `cap`.
pub(super) open spec fn fired_by(slot: Shown, cap: i64) -> bool { slot.fired matches Some(at) && at <= cap }

}

/// The instant to which `asked` arms a slot, or `None` where it empties the slot. `current` is the event in the slot, and `full`
/// says that the row has room for no other slot.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> (names_current(asked, current) && editable(asked_time(asked), current is None, full)),
    match out {
        // No edit reaches an event that it does not name.
        Ok(at) => names_current(asked, current) && at == asked_time(asked)
            && (at matches Some(at) ==> 0 <= at && (current is Some || !full)),
        Err(Refusal::StaleEvent) => !names_current(asked, current),
        Err(Refusal::InvalidTime) => names_current(asked, current) && (asked_time(asked) matches Some(at) && at < 0),
        Err(Refusal::Limit) => names_current(asked, current) && current is None && full
            && (asked_time(asked) matches Some(at) && at >= 0),
        Err(Refusal::InvalidRole) => false,
    },
))]
pub(super) fn judge_edit(current: Option<u128>, asked: Asked, full: bool) -> Result<Option<i64>, Refusal> {
    let at = match asked {
        Asked::Set { at } => at,
        Asked::Move { event, at } => match current {
            Some(held) if held == event => at,
            _ => return Err(Refusal::StaleEvent),
        },
        Asked::Cancel { event } => return match current {
            Some(held) if held != event => Err(Refusal::StaleEvent),
            _ => Ok(None),
        },
    };
    if at < 0 { return Err(Refusal::InvalidTime); }
    if current.is_none() && full { return Err(Refusal::Limit); }
    Ok(Some(at))
}

/// Whether a slot that has the event `current` may be armed with `event`: a real id, and another one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == fresh(event, current)))]
pub(super) fn is_new_event(event: u128, current: Option<u128>) -> bool {
    event != 0 && match current { Some(held) => held != event, None => true }
}

/// Whether the slot fires `event` at `now`: it waits for that event, and its instant has come.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == due(slot.event, slot.at, slot.fired, event, now)))]
pub(super) fn fires(slot: Shown, event: u128, now: i64) -> bool {
    slot.fired.is_none() && slot.event == event && slot.at <= now
}

/// What the end of `event` leaves in the slot of an interest that holds the event `current`. `again` says that a selected
/// change was committed after the firing of `current`. An event that is gone can still be ended.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out matches Ok(InterestEnd::Again)) <==> rearm(current, event, again),
    match out {
        // No change that came after the firing is lost with its event.
        Ok(InterestEnd::Again) => again && current == Some(event),
        Ok(InterestEnd::Quiet) => current is None || (current == Some(event) && !again),
        Err(refused) => refused is StaleEvent && current is Some && current != Some(event),
    },
))]
pub(super) fn end_interest_event(current: Option<u128>, event: u128, again: bool) -> Result<InterestEnd, Refusal> {
    match current {
        None => Ok(InterestEnd::Quiet),
        Some(held) if held != event => Err(Refusal::StaleEvent),
        Some(_) => Ok(if again { InterestEnd::Again } else { InterestEnd::Quiet }),
    }
}

/// Whether the arming of `event` for `at`, which stood at the cut of a restore to `cap`, is the one that `slot` came from. A slot
/// that a later restore made is none of the cut. An interest is armed again whatever its slot held.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (slot.at == at && match origin {
        Origin::Write => slot.event == event,
        Origin::Restore { arming, marker } => from_cut(arming, marker, event, cap),
        Origin::Interest => false,
    }),
))]
pub(super) fn came_from(slot: Shown, origin: Origin, event: u128, at: i64, cap: u64) -> bool {
    slot.at == at && match origin {
        Origin::Write => slot.event == event,
        Origin::Restore { arming, marker } => arming == event && marker <= cap,
        Origin::Interest => false,
    }
}

/// What a restore to `cap` does with an arming for `at`. `slot` is the slot that came from it, if one did ([`came_from`]),
/// `fired` says that the row's slot has a firing that waits, and `now` is the latest time that the clock can show.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Survives <==> (slot matches Some(slot) && retained(slot.fired, cap)),
    out is AsArmed <==> (!(out is Survives) && reuse(at, fired, now)),
    out is Survives <==> (slot matches Some(slot) && (slot.fired is None || fired_by(slot, cap))),
    // An event that somebody may have acted on after the cut never comes back under its own id.
    out is AsArmed ==> now < at && !fired,
    out is Again ==> at <= now || fired,
))]
pub(super) fn restored(slot: Option<Shown>, at: i64, fired: bool, cap: i64, now: i64) -> Restored {
    if let Some(slot) = slot {
        let stands = match slot.fired { Some(at) => at <= cap, None => true };
        if stands { return Restored::Survives; }
    }
    if at <= now || fired { Restored::Again } else { Restored::AsArmed }
}
