//! The publication order of one acknowledged group. The sending seat owns the group, its prefix installs, the writer that
//! admitted it is still the writer, the packs its commit makes due are decided and their evidence is kept, the seat still
//! owns it, and only then is the group acknowledged. The first stage starts from [`Settled`], which only the log's
//! acknowledgement of the group forms, and the last one, [`Released`], is what an applied answer needs. Each stage is a token only this module constructs, and each
//! transition consumes the token before it, so the type checker carries the order through the asynchronous publish path
//! and Verus checks every transition.

#![allow(unexpected_cfgs)]

use super::{FullEvidence, RolledEvidence, packs_due};
use crate::acknowledged::Settled;
#[cfg(verus_keep_ghost)]
use super::obligations;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The sending seat owned the group ending at `through` under writer epoch `epoch` when this was taken.
pub(crate) struct Owned { through: u64, epoch: u64 }

/// The group's prefix was installed while its sending seat owned it.
pub(crate) struct Installed { through: u64, epoch: u64 }

/// The installed group's writer epoch is still this database's writer.
pub(crate) struct Authorized { through: u64, epoch: u64 }

/// The authorized group with the pack obligations its commit made due.
pub(crate) struct Due { through: u64, epoch: u64, rolled: bool, full: bool }

/// The authorized group's due pack evidence is kept, or held by the work that keeps it.
pub(crate) struct Kept { through: u64, epoch: u64 }

/// The kept group's sending seat owns it again: only this stage may be acknowledged.
pub(crate) struct Confirmed { through: u64, epoch: u64 }

/// The confirmed group whose end is the writer's acknowledged end: its own receipts may be answered. The interval is
/// the positions after `before` through `through`.
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
pub(crate) struct Released { before: u64, through: u64 }

#[cfg(verus_keep_ghost)]
verus! {
    /// The acknowledged end of the writer of epoch `epoch` after one step from `prior`: the seat serving under `serving`
    /// acknowledges the confirmed group ending at `through` under `group_epoch`. Only a step the seat serves under the
    /// writer's epoch, for a group of that epoch, at or past the end, moves it. [`Confirmed::acknowledge`] takes exactly
    /// this step; link area `acknowledged_end` proves it equal to Lean `RTDB.System.SuccessorCut.ackMove`.
    pub(crate) open spec fn ack_move(epoch: u64, prior: u64, serving: Option<u64>, through: u64, group_epoch: u64) -> u64 {
        if serving == Some(epoch) && group_epoch == epoch && prior <= through { through } else { prior }
    }

    impl Owned {
        pub(crate) closed spec fn group(self) -> (u64, u64) { (self.through, self.epoch) }
    }

    impl Installed {
        pub(crate) closed spec fn group(self) -> (u64, u64) { (self.through, self.epoch) }
    }

    impl Authorized {
        pub(crate) closed spec fn group(self) -> (u64, u64) { (self.through, self.epoch) }
    }

    impl Due {
        pub(crate) closed spec fn group(self) -> (u64, u64) { (self.through, self.epoch) }

        pub(crate) closed spec fn obligations(self) -> (bool, bool) { (self.rolled, self.full) }
    }

    impl Kept {
        pub(crate) closed spec fn group(self) -> (u64, u64) { (self.through, self.epoch) }
    }

    impl Confirmed {
        pub(crate) closed spec fn group(self) -> (u64, u64) { (self.through, self.epoch) }
    }

    impl Released {
        /// The position before the group's first entry, and its last entry's position.
        pub(crate) closed spec fn positions(&self) -> (u64, u64) { (self.before, self.through) }
    }
}

/// The sending seat owns the acknowledged group exactly when it is the writer that sent it and still holds its packets
/// settled.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == (same_writer && settled),
        out matches Some(owned) ==> owned.group() == (group.group().1, group.group().2),
))]
pub(crate) fn owned(group: &Settled, same_writer: bool, settled: bool) -> Option<Owned> {
    let (through, epoch) = (group.through(), group.epoch());
    if same_writer && settled { Some(Owned { through, epoch }) } else { None }
}

impl Owned {
    /// The only way to the installed stage: called once the owned group's prefix is installed.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.group() == self.group(),
    ))]
    pub(crate) fn installed(self) -> Installed {
        Installed { through: self.through, epoch: self.epoch }
    }
}

impl Installed {
    /// Admits the installed group only while `current`, the database's writer epoch, is the group's own.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == (current == Some(self.group().1)),
            out matches Some(authorized) ==> authorized.group() == self.group(),
    ))]
    pub(crate) fn authorized(self, current: Option<u64>) -> Option<Authorized> {
        match current {
            Some(epoch) if epoch == self.epoch => Some(Authorized { through: self.through, epoch: self.epoch }),
            _ => None,
        }
    }
}

impl Authorized {
    /// Decides the packs the group's commit makes due, by the shared rule over the group's own end: the commit moved the
    /// seat's acknowledged head from `before`, on a segment whose records start after `segment_base`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.group() == self.group(),
            out.obligations() == obligations(before, self.group().0, segment_base),
    ))]
    pub(crate) fn due(self, before: u64, segment_base: u64) -> Due {
        let (rolled, full) = packs_due(before, self.through, segment_base);
        Due { through: self.through, epoch: self.epoch, rolled, full }
    }
}

impl Due {
    /// Whether the fenced segments' packs are due.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == self.obligations().0,
    ))]
    pub(crate) fn rolled(&self) -> bool { self.rolled }

    /// Whether the seat's own full packs are due.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == self.obligations().1,
    ))]
    pub(crate) fn full(&self) -> bool { self.full }

    /// Keeps the group only when every due obligation was discharged by the group's own writer: the fenced segments'
    /// when rolled packs are due, and the seat's own full packs through the group's end when they are due.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == (
                (self.obligations().0 ==> (rolled matches Some(r) && r.writer() == self.group().1))
                && (self.obligations().1 ==> (full matches Some(f) && f.covers() == (self.group().1, self.group().0)))
            ),
            out matches Some(kept) ==> kept.group() == self.group(),
    ))]
    pub(crate) fn kept(self, rolled: Option<RolledEvidence>, full: Option<FullEvidence>) -> Option<Kept> {
        if self.rolled {
            match &rolled {
                Some(evidence) if evidence.epoch() == self.epoch => {}
                _ => return None,
            }
        }
        if self.full {
            match &full {
                Some(evidence) if evidence.epoch() == self.epoch && evidence.through() == self.through => {}
                _ => return None,
            }
        }
        Some(Kept { through: self.through, epoch: self.epoch })
    }
}

impl Kept {
    /// Confirms the kept group with a fresh ownership token of the same group, taken after its evidence was kept.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == (owned.group() == self.group()),
            out matches Some(confirmed) ==> confirmed.group() == self.group(),
    ))]
    pub(crate) fn confirmed(self, owned: Owned) -> Option<Confirmed> {
        if owned.through == self.through && owned.epoch == self.epoch {
            Some(Confirmed { through: self.through, epoch: self.epoch })
        } else {
            None
        }
    }
}

impl Confirmed {
    /// The acknowledged end after acknowledging the confirmed group on the writer the seat serves under epoch
    /// `serving`, whose end is `acknowledged`: only the writer serving under the group's own epoch acknowledges it, and
    /// its end never moves back. A withdrawn writer is served under no epoch, so its end stays where it withdrew.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == (serving == Some(self.group().1) && acknowledged <= self.group().0),
            out matches Some(end) ==> end == self.group().0,
            match out { Some(end) => end, None => acknowledged }
                == ack_move(self.group().1, acknowledged, serving, self.group().0, self.group().1),
    ))]
    pub(crate) fn acknowledge(&self, serving: Option<u64>, acknowledged: u64) -> Option<u64> {
        match serving {
            Some(epoch) if epoch == self.epoch && acknowledged <= self.through => Some(self.through),
            _ => None,
        }
    }

    /// Releases the group's own receipts once `acknowledged`, the serving writer's acknowledged end, is the group's own
    /// end. `group` supplies the first position, which the stages do not carry.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == (self.group() == (group.group().1, group.group().2) && acknowledged == self.group().0),
            out matches Some(released) ==> released.positions() == (group.group().0, group.group().1),
    ))]
    pub(crate) fn released(self, group: &Settled, acknowledged: u64) -> Option<Released> {
        if group.through() == self.through && group.epoch() == self.epoch && acknowledged == self.through {
            Some(Released { before: group.before(), through: self.through })
        } else {
            None
        }
    }
}

impl Released {
    /// Whether `position` is one of the released group's own entries.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (self.positions().0 < position <= self.positions().1),
    ))]
    pub(crate) fn holds(&self, position: u64) -> bool { self.before < position && position <= self.through }

    /// The group's first and last position. Only positions the group holds are answered through it, so an interval
    /// that is empty, which no acknowledged group has, answers nothing.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures self.positions().0 < self.positions().1 ==>
            out == ((self.positions().0 + 1) as u64, self.positions().1),
    ))]
    pub(crate) fn interval(&self) -> (u64, u64) { (self.before.saturating_add(1), self.through) }
}
