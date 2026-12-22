//! A direct conditional head write changes only the annex. A seal
//! and a create-only birth cannot introduce a collection claim.

#![allow(unexpected_cfgs)]

use crate::WitnessedDeadline;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Logkeeper proposes an empty annex for every cold birth. The
/// adapter can subsequently bind birth evidence and deadline roots.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (version == 1 && cold && length == 0),
))]
pub(super) fn birth(version: u64, cold: bool, length: usize) -> bool {
    version == 1 && cold && length == 0
}

/// A single seal or direct edit always takes the next version of an
/// open head. An intervening private restore can expose several seals.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!ended && next == current + 1),
))]
pub(super) fn successor(current: u64, next: u64, ended: bool) -> bool {
    !ended && current.checked_add(1) == Some(next)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!ended && same_owner && current < next),
))]
pub(super) fn exposes(current: u64, next: u64, ended: bool, same_owner: bool) -> bool {
    !ended && same_owner && current < next
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (
        !ended && same_owner && same_feed && same_head
        && next.1 == current.1 && next.0 == current.0 + 1
    ),
))]
pub(super) fn accepts(
    current: (u64, u128),
    next: (u64, u128),
    ended: bool,
    same_owner: bool,
    same_feed: bool,
    same_head: bool,
) -> bool {
    same_owner
        && same_feed
        && same_head
        && next.1 == current.1
        && successor(current.0, next.0, ended)
}

/// The protected fields of a decoded head. The enclosing decoder
/// already checks that each claim lies within its own floor.
#[derive(Clone, Copy)]
pub(super) struct History {
    pub floor: u64,
    pub collected: u64,
    pub held: Option<(u64, WitnessedDeadline)>,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn retains(old: History, new: History) -> bool {
    old.floor <= new.floor && old.collected == new.collected && old.held == new.held
}

pub(super) open spec fn permitted(old: History, new: History) -> bool {
    retains(old, new) || (old.floor == new.floor && new.collected ==
        match old.held { None => old.collected, Some((at, _)) => at })
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == retains(old, new),))]
fn carries(old: History, new: History) -> bool {
    if old.floor > new.floor || old.collected != new.collected {
        return false;
    }
    match (old.held, new.held) {
        (None, None) => true,
        (Some((at, deadline)), Some((next, until))) => {
            #[cfg(verus_keep_ghost)]
            proof! {
                deadline.from_instant();
                until.from_instant();
            }
            at == next && deadline.as_micros() == until.as_micros()
        }
        _ => false,
    }
}

/// A birth starts at zero. A seal can replace the writer, park the
/// database or end it, but cannot select a different floor or claim.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match prior {
        None => new.floor == 0 && new.collected == 0 && new.held is None,
        Some(old) => old == new,
    },
))]
pub(super) fn sealed(prior: Option<History>, new: History) -> bool {
    let old = match prior {
        Some(held) => held,
        None => History { floor: 0, collected: 0, held: None },
    };
    old.floor == new.floor && carries(old, new)
}

/// A floor raise preserves both collection fields. Changing either
/// one at a fixed floor can release only the previously held claim.
/// The collector still owns the journal and clock checks.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == permitted(old, new),))]
pub(super) fn direct(old: History, new: History) -> bool {
    if carries(old, new) {
        return true;
    }
    let released = match old.held {
        None => old.collected,
        Some((at, _)) => at,
    };
    old.floor == new.floor && new.collected == released
}

/// A reader can edit its public observation. Compare every exposed
/// field against the original stored version, epoch and seal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (stored == observed && same_pool && same_head && same_annex && same_cut),
))]
pub(super) fn observes(
    stored: (u64, u64, u64),
    observed: (u64, u64, u64),
    same_pool: bool,
    same_head: bool,
    same_annex: bool,
    same_cut: bool,
) -> bool {
    stored.0 == observed.0
        && stored.1 == observed.1
        && stored.2 == observed.2
        && same_pool
        && same_head
        && same_annex
        && same_cut
}

/// A move and a resume both reserve a parked head. Once selected,
/// either must be addressed explicitly by the next control edit.
#[derive(Clone, Copy)]
pub(crate) enum ControlBasis {
    Unfenced,
    Moving(u128),
    Resuming,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!ended && actual == expected && (cold || actual is Resuming)),
))]
pub(super) fn selects(actual: ControlBasis, expected: ControlBasis, cold: bool, ended: bool) -> bool {
    if ended {
        return false;
    }
    match (actual, expected) {
        (ControlBasis::Unfenced, ControlBasis::Unfenced) => cold,
        (ControlBasis::Moving(held), ControlBasis::Moving(id)) => cold && held == id,
        (ControlBasis::Resuming, ControlBasis::Resuming) => true,
        _ => false,
    }
}
