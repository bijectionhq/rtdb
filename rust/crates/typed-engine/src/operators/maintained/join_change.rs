//! What a live join tells when one row comes or leaves.
//!
//! A join shows pairs, and rows of either side alone. A change of one row moves three things: its pairs, the row itself where
//! it stands alone, and the rows of the other side that stood alone without it or do so now. Each weight here is what a fresh
//! join shows after the change without what it showed before, and [`Join::of_mode`] gives the same table that a fresh join
//! reads. The Verus area is `join_change`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_typed_model::{maintained::Refusal, query::equijoin::Mode};
#[cfg(verus_keep_ghost)]
use rtdb_typed_model::query::join_mode::{right_shown, stands_alone};

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Join {
    Inner,
    Left,
    Right,
    Full,
    Semi,
    Anti,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Side {
    Left,
    Right,
}

/// What a row of the other side has to tell.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct PeerMoves {
    /// The weight of its pair with the row that changed, where the join shows pairs.
    pub(super) pair: Option<i64>,
    /// The weight of the row alone, where it stands alone now and did not before, or the other way round.
    pub(super) alone: Option<i64>,
}

#[cfg(verus_keep_ghost)]
verus! {
/// A row of `side` is shown alone, where `matched` says whether it has a partner.
pub open spec fn alone(kind: Join, side: Side, matched: bool) -> bool {
    match (kind, side) {
        (Join::Left, Side::Left) | (Join::Anti, Side::Left) | (Join::Full, _) | (Join::Right, Side::Right) => !matched,
        (Join::Semi, Side::Left) => matched,
        _ => false,
    }
}

pub open spec fn gives_pairs(kind: Join) -> bool { !(kind is Semi || kind is Anti) }

/// How often a fresh join shows a row alone that has `copies`.
pub open spec fn shown_alone(kind: Join, side: Side, copies: int, matched: bool) -> int {
    if alone(kind, side, matched) { copies } else { 0 }
}

/// How often a fresh join shows a pair whose rows have these copies.
pub open spec fn shown_pair(kind: Join, one: int, other: int) -> int { if gives_pairs(kind) { one * other } else { 0 } }

pub open spec fn weight_of(told: Option<i64>) -> int {
    match told {
        Some(weight) => weight as int,
        None => 0,
    }
}

pub open spec fn is_count(number: int) -> bool { i64::MIN <= number <= i64::MAX }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Join {
    /// The live join that shows what a fresh join of `mode` shows.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        gives_pairs(out) == right_shown(mode),
        forall|matched: bool| #[trigger] alone(out, Side::Left, matched) == stands_alone(mode, matched),
        forall|matched: bool| !#[trigger] alone(out, Side::Right, matched),
    ))]
    pub(super) fn of_mode(mode: Mode) -> Self {
        match mode {
            Mode::Inner => Self::Inner,
            Mode::Left => Self::Left,
            Mode::Semi => Self::Semi,
            Mode::Anti => Self::Anti,
        }
    }

    /// Whether a row of `side` is shown alone.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == alone(self, side, matched)))]
    pub(super) fn single(self, side: Side, matched: bool) -> bool {
        match (self, side) {
            (Self::Left | Self::Anti, Side::Left) | (Self::Right, Side::Right) | (Self::Full, _) => !matched,
            (Self::Semi, Side::Left) => matched,
            _ => false,
        }
    }

    /// Whether the join shows pairs.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == gives_pairs(self)))]
    pub(super) fn pairs(self) -> bool { !matches!(self, Self::Semi | Self::Anti) }

    /// Whether a left row is shown alone for some partners and not for others, so that they have to be counted.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (alone(self, Side::Left, true) != alone(self, Side::Left, false)),
    ))]
    pub(super) fn counts_matches(self) -> bool { matches!(self, Self::Left | Self::Full | Self::Semi | Self::Anti) }

    /// Whether no right row is ever shown alone.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == forall|matched: bool| !#[trigger] alone(self, Side::Right, matched),
    ))]
    pub(super) fn never_right_alone(self) -> bool {
        #[cfg(verus_keep_ghost)]
        proof! { assert(alone(self, Side::Right, false) == (self is Right || self is Full)); }
        !matches!(self, Self::Right | Self::Full)
    }

    /// Whether a change has anything to tell of the rows of `other`, which had a partner as `before` says and have one as
    /// `after` says.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (gives_pairs(self) || alone(self, other, before) != alone(self, other, after)),
    ))]
    pub(super) fn reaches_peers(self, other: Side, before: bool, after: bool) -> bool {
        self.pairs() || self.single(other, before) != self.single(other, after)
    }

    /// What a row of `other` with `count` copies has to tell when `delta` copies of its partner come or leave.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(told) ==> {
            &&& weight_of(told.pair) == shown_pair(self, delta as int, count as int)
            &&& weight_of(told.alone) == shown_alone(self, other, count as int, after) - shown_alone(self, other, count as int, before)
            &&& told.pair is Some == gives_pairs(self)
            &&& told.alone is Some == (alone(self, other, before) != alone(self, other, after))
        },
        out is Ok == (is_count(shown_pair(self, delta as int, count as int))
            && is_count(shown_alone(self, other, count as int, after) - shown_alone(self, other, count as int, before))),
    ))]
    pub(super) fn peer_moves(self, other: Side, count: i64, delta: i64, before: bool, after: bool) -> Result<PeerMoves, Refusal> {
        let pair = if self.pairs() {
            match delta.checked_mul(count) {
                Some(weight) => Some(weight),
                None => return Err(Refusal::Overflow),
            }
        } else {
            None
        };
        let (was, now) = (self.single(other, before), self.single(other, after));
        let alone = if was == now {
            None
        } else if now {
            Some(count)
        } else {
            match 0i64.checked_sub(count) {
                Some(weight) => Some(weight),
                None => return Err(Refusal::Overflow),
            }
        };
        Ok(PeerMoves { pair, alone })
    }
}
