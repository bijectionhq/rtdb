//! What an edit, a firing, a consumption and a restore do with one deadline slot of a row.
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
    Reaction,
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

/// Which slot of a reaction a cut leaves.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum AtCut {
    /// The one that stands at the cut.
    Held,
    /// The one that stands now.
    Current,
    /// The arming at the cut, under an id that nobody has seen.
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

/// Both name one arming, whether it fired or not.
pub(super) open spec fn one_arming(one: Shown, other: Shown) -> bool { one.event == other.event && one.at == other.at }

}

/// The instant to which `asked` arms a slot, or `None` where it empties the slot. `current` is the event in the slot, and `full`
/// says that the row has room for no other slot.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        // No edit reaches an event that it does not name.
        Ok(at) => names_current(asked, current) && at == asked_time(asked)
            && (at matches Some(at) ==> 0 <= at && (current is Some || !full)),
        Err(Refusal::StaleEvent) => !names_current(asked, current),
        Err(Refusal::InvalidTime) => asked_time(asked) matches Some(at) && at < 0,
        Err(Refusal::Limit) => asked_time(asked) is Some && current is None && full,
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
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (event != 0 && current != Some(event))))]
pub(super) fn is_new_event(event: u128, current: Option<u128>) -> bool {
    event != 0 && match current { Some(held) => held != event, None => true }
}

/// Whether the slot fires `event` at `now`: it waits for that event, and its instant has come.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (slot.fired is None && slot.event == event && slot.at <= now)))]
pub(super) fn fires(slot: Shown, event: u128, now: i64) -> bool {
    slot.fired.is_none() && slot.event == event && slot.at <= now
}

/// Whether the wake of a reaction is needed again, once the firing of `event` has consumed the changes through `through`.
/// `observed` is the newest change that the wake covers. Only the firing that waits is consumed, and once.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> slot.fired is Some && slot.event == event,
    // The wake ends only if it covered nothing newer.
    out matches Ok(again) ==> again == (through < observed),
    out matches Err(refused) ==> refused is StaleEvent,
))]
pub(super) fn wakes_again(slot: Shown, event: u128, through: u64, observed: u64) -> Result<bool, Refusal> {
    if slot.fired.is_none() || slot.event != event { return Err(Refusal::StaleEvent); }
    Ok(through < observed)
}

/// Whether the arming of `event` for `at`, which stood at the cut of a restore to `cap`, is the one that `slot` came from. A slot
/// that a later restore made is none of the cut. A reaction is brought back by [`at_cut`].
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (slot.at == at && match origin {
        Origin::Write => slot.event == event,
        Origin::Restore { arming, marker } => arming == event && marker <= cap,
        Origin::Reaction => false,
    }),
))]
pub(super) fn came_from(slot: Shown, origin: Origin, event: u128, at: i64, cap: u64) -> bool {
    slot.at == at && match origin {
        Origin::Write => slot.event == event,
        Origin::Restore { arming, marker } => arming == event && marker <= cap,
        Origin::Reaction => false,
    }
}

/// Which slot of a reaction stands after a restore to `cap`. `held` is the one of the history at the cut, and `now` the one of
/// the history that the restore leaves.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        // A firing stays only if it was at or before the cut.
        AtCut::Held => fired_by(held, cap) || (held.fired is None && now matches Some(now) && now.fired is None && one_arming(held, now)),
        AtCut::Current => now matches Some(now) && fired_by(now, cap) && one_arming(held, now),
        // It fired after the cut, or its event is gone: the old id is spent.
        AtCut::Again => !fired_by(held, cap)
            && (now matches Some(now) ==> !one_arming(held, now) || (now.fired is Some && !fired_by(now, cap)) || held.fired is Some),
    },
))]
pub(super) fn at_cut(held: Shown, now: Option<Shown>, cap: i64) -> AtCut {
    match held.fired { Some(at) if at <= cap => return AtCut::Held, _ => {} }
    let Some(now) = now else { return AtCut::Again };
    if now.event != held.event || now.at != held.at { return AtCut::Again; }
    match now.fired {
        Some(at) => if at <= cap { AtCut::Current } else { AtCut::Again },
        None => if held.fired.is_none() { AtCut::Held } else { AtCut::Again },
    }
}

/// What a restore to `cap` does with an arming for `at`. `slot` is the slot that came from it, if one did ([`came_from`]),
/// `fired` says that the row's slot has a firing that waits, and `now` is the latest time that the clock can show.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Survives <==> slot matches Some(slot) && (slot.fired is None || fired_by(slot, cap)),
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

/// Whether an arming stands above `floor`, by the version that wrote it. One whose version nobody states stays.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (written matches Some(at) ==> at > floor)))]
pub(super) fn written_above(written: Option<u64>, floor: u64) -> bool {
    match written { Some(at) => at > floor, None => true }
}
