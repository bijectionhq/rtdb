//! Whose turn it is to refresh a head.
//!
//! One refresh runs at a time. A caller that finds one running, or finds a round that waits, joins the waiting round. So
//! the refresh it answers from starts after the caller asked. Verus area `fresh_cut`.

#![allow(unexpected_cfgs)]

use rtdb_log::{RoundJoin, join_round};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A round that nobody has started. Its joiners hear of the result on `channel`.
pub(super) struct Round<C> {
    pub(super) id: u64,
    pub(super) extra: bool,
    pub(super) channel: C,
}

pub(super) struct Turns<C> {
    next_id: u64,
    running: bool,
    waiting: Option<Round<C>>,
}

#[cfg(verus_keep_ghost)]
verus! {

impl<C> Turns<C> {
    pub closed spec fn runs(self) -> bool { self.running }

    pub closed spec fn waits(self) -> Option<Round<C>> { self.waiting }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<C> Turns<C> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out.runs(), out.waits() is None))]
    pub(super) const fn idle() -> Self { Self { next_id: 0, running: false, waiting: None } }

    /// Joins a round with a caller that asks for `extra`. `None` tells the caller to refresh at once.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires call_requires(channel, ()), forall|open: &C| #[trigger] call_requires(listen, (open,)),
        ensures match out {
            None => !old(self).runs() && old(self).waits() is None && final(self).runs() && final(self).waits() is None,
            Some((id, heard)) => {
                &&& old(self).runs() || old(self).waits() is Some
                &&& final(self).runs() == old(self).runs()
                &&& final(self).waits() matches Some(round) && round.id == id
                    && round.extra == (extra || (old(self).waits() matches Some(open) && open.extra))
                    && (old(self).waits() matches Some(open) ==> round.id == open.id && round.channel == open.channel)
                    && call_ensures(listen, (&round.channel,), heard)
            },
        },
    ))]
    pub(super) fn enter<J, F: FnOnce() -> C, L: FnOnce(&C) -> J>(&mut self, extra: bool, channel: F, listen: L) -> Option<(u64, J)> {
        if let RoundJoin::Send = join_round(self.waiting.is_some(), self.running) {
            self.running = true;
            return None;
        }
        let round = match self.waiting.take() {
            Some(open) => Round { id: open.id, extra: open.extra || extra, channel: open.channel },
            None => {
                let id = self.next_id;
                self.next_id = id.wrapping_add(1);
                Round { id, extra, channel: channel() }
            }
        };
        let joined = (round.id, listen(&round.channel));
        self.waiting = Some(round);
        Some(joined)
    }

    /// Drops the waiting round while no refresh runs, if `heard` finds no joiner left on its channel.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires forall|open: &C| #[trigger] call_requires(heard, (open,)),
        ensures
            final(self).runs() == old(self).runs(),
            final(self).waits() == old(self).waits() || (!old(self).runs() && final(self).waits() is None
                && (old(self).waits() matches Some(open) && call_ensures(heard, (&open.channel,), false))),
    ))]
    pub(super) fn drop_unheard<H: FnOnce(&C) -> bool>(&mut self, heard: H) {
        if self.running { return; }
        let unheard = match &self.waiting {
            Some(open) => !heard(&open.channel),
            None => false,
        };
        if unheard { self.waiting = None; }
    }

    /// Hands the waiting round to one of its joiners, who then refreshes for all of them.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some == (!old(self).runs() && (old(self).waits() matches Some(open) && open.id == mine)),
        out is Some ==> out == old(self).waits() && final(self).runs() && final(self).waits() is None,
        out is None ==> *final(self) == *old(self),
    ))]
    pub(super) fn promote(&mut self, mine: u64) -> Option<Round<C>> {
        let joined = match &self.waiting {
            Some(open) => open.id == mine,
            None => false,
        };
        if self.running || !joined { return None; }
        self.running = true;
        self.waiting.take()
    }

    /// The refresh that ran is over.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures !final(self).runs(), final(self).waits() == old(self).waits()))]
    pub(super) fn land(&mut self) { self.running = false; }
}
