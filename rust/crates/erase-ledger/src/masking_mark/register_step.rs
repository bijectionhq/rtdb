//! What each owner of a masking mark writes over the register that it was shown. Every write goes out by
//! [`RegisterStore::exchange`](rtdb_store::register::RegisterStore::exchange).
//!
//! No step moves a mark back, writes over a closed mark, or counts an entry that is not the next one.
//! Verus area `mark_register`.

#![allow(unexpected_cfgs)]

use rtdb_store::register::Ruling;
use rtdb_storage_encoding::algebra::join;
#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::algebra::join::mark_covers;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::decision::may_pass;
#[cfg(verus_keep_ghost)]
use super::decision::{natural, passes};

/// The register's value. A closed mark never moves again.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(deny_unknown_fields))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub(crate) struct MarkRegister {
    pub(crate) erase: Option<u64>,
    pub(crate) entries: u64,
    #[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(default, skip_serializing_if = "std::ops::Not::not"))]
    pub(crate) closed: bool,
}

/// Why a mark is not opened or raised.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum MarkRefusal {
    /// The database ended.
    Closed,
    /// There is no register. The entry that asks for the raise followed one, so it was lost.
    Missing,
    /// The mark has not reached the erase before, or the entry is not the next one.
    Skipped,
}

#[cfg(verus_keep_ghost)]
verus! {

/// What the register may hold after it held `held`: it stood open, its mark does not fall, and it counts at most one
/// entry more.
pub(crate) open spec fn follows(held: Option<MarkRegister>, next: MarkRegister) -> bool {
    match held {
        Some(held) => {
            &&& !held.closed
            &&& mark_covers(next.erase, held.erase)
            &&& next.entries == held.entries || next.entries == held.entries + 1
        },
        None => next.erase is None && next.entries == 0,
    }
}

pub(crate) open spec fn shown(held: Option<&MarkRegister>) -> Option<MarkRegister> {
    match held { Some(held) => Some(*held), None => None }
}

/// The entry with this number, which follows the erase at `after`, is the next one that the mark may count.
pub(crate) open spec fn is_next(held: MarkRegister, after: Option<u64>, number: u64) -> bool {
    passes(natural(held.erase), natural(after)) && held.entries + 1 == number
}

}

/// Closes the mark where it stands. A database that never had one gets a closed mark at no position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Ruling::Keep => held matches Some(held) && held.closed,
    Ruling::Write(next) => {
        &&& follows(shown(held), next)
        &&& next.closed
        &&& held matches Some(held) ==> next.erase == held.erase && next.entries == held.entries
    },
    Ruling::Refuse(_) => false,
}))]
pub(crate) fn closing(held: Option<&MarkRegister>) -> Ruling<MarkRegister, MarkRefusal> {
    match held {
        Some(held) if held.closed => Ruling::Keep,
        Some(held) => Ruling::Write(MarkRegister { erase: held.erase, entries: held.entries, closed: true }),
        None => Ruling::Write(MarkRegister { erase: None, entries: 0, closed: true }),
    }
}

/// Gives a database without a register a mark at no position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Ruling::Keep => held matches Some(held) && !held.closed,
    Ruling::Write(next) => held is None && follows(shown(held), next) && !next.closed,
    Ruling::Refuse(refusal) => refusal is Closed && (held matches Some(held) && held.closed),
}))]
pub(crate) fn opening(held: Option<&MarkRegister>) -> Ruling<MarkRegister, MarkRefusal> {
    match held {
        Some(held) if held.closed => Ruling::Refuse(MarkRefusal::Closed),
        Some(_) => Ruling::Keep,
        None => Ruling::Write(MarkRegister { erase: None, entries: 0, closed: false }),
    }
}

/// Raises the mark to `to`, the erase of the entry that carries `number`. `after` is the erase before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Ruling::Keep => held matches Some(held) && mark_covers(held.erase, Some(to)),
    Ruling::Write(next) => held matches Some(held) && {
        &&& !mark_covers(held.erase, Some(to))
        &&& follows(Some(*held), next)
        &&& next == (MarkRegister { erase: Some(to), entries: number, closed: false })
        &&& is_next(*held, after, number)
    },
    Ruling::Refuse(MarkRefusal::Missing) => held is None,
    Ruling::Refuse(MarkRefusal::Closed) => held matches Some(held) && held.closed && !mark_covers(held.erase, Some(to)),
    Ruling::Refuse(MarkRefusal::Skipped) => held matches Some(held) && !held.closed
        && !mark_covers(held.erase, Some(to)) && !is_next(*held, after, number),
}))]
pub(crate) fn advancing(held: Option<&MarkRegister>, to: u64, after: Option<u64>, number: u64) -> Ruling<MarkRegister, MarkRefusal> {
    let Some(held) = held else { return Ruling::Refuse(MarkRefusal::Missing) };
    if join::reaches(held.erase, Some(to)) { return Ruling::Keep; }
    let Some(raised) = crate::mark_step::raised(held.erase, held.closed, Some(to)) else {
        return Ruling::Refuse(MarkRefusal::Closed);
    };
    if !may_pass(held.erase, after) || held.entries == u64::MAX || held.entries + 1 != number {
        return Ruling::Refuse(MarkRefusal::Skipped);
    }
    Ruling::Write(MarkRegister { erase: raised, entries: number, closed: false })
}
