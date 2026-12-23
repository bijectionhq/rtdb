//! Where a control record may stand against the state that replay has folded.
//!
//! The Verus area `control_order` proves each rule. Positions of the log are plain numbers here: a record stands directly
//! after `at` only where `at + 1` exists.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The greatest time below which no reader needs an old version: the least of the history floor, the oldest scoped hold and
/// the oldest pin.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= floor,
    hold matches Some(held) ==> out <= held,
    pin matches Some(pinned) ==> out <= pinned,
    out == floor || hold == Some(out) || pin == Some(out),
))]
pub(super) fn horizon(floor: i64, hold: Option<i64>, pin: Option<i64>) -> i64 {
    let held = match hold { Some(held) if held < floor => held, _ => floor };
    match pin { Some(pinned) if pinned < held => pinned, _ => held }
}

/// Whether a cold replacement planned over the root through `planned` may be published at `at`: after that root, and not
/// while a flush cut waits for its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (!cutting && planned < at)))]
pub(super) fn follows_its_plan(planned: u64, at: u64, cutting: bool) -> bool { !cutting && planned < at }

/// Whether the record at `at` is the first of a fork: directly after the parent's records through `inherited`, on a state
/// that ends there and opened from no root of its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (!rooted && inherited + 1 == at && head == inherited)))]
pub(super) fn opens_fork(rooted: bool, inherited: u64, head: u64, at: u64) -> bool {
    !rooted && inherited < at && at - inherited == 1 && head == inherited
}

/// What a restore's scope says of its own place, beside the record that carries it.
#[derive(Clone, Copy)]
pub(super) struct RestorePlace {
    /// The epoch of the successor that the scope names, and the epoch that wrote the record.
    pub(super) successor: u64,
    pub(super) epoch: u64,
    /// The physical end of the log that was cut, and the position of the record.
    pub(super) cut_end: u64,
    pub(super) at: u64,
    /// The time of the cut, where its proof has one, and the cap that the record gives.
    pub(super) time: Option<i64>,
    pub(super) cap: i64,
    /// Whether the cut is the birth of a fork, whose record has a cap although its cut has no time.
    pub(super) of_birth: bool,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RestorePlace {
    /// Whether the successor itself wrote the record, directly after the end that it cut, with the cap of its cut.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self.successor == self.epoch && self.cut_end + 1 == self.at && match self.time {
            Some(time) => time == self.cap,
            None => self.cap == i64::MIN || self.of_birth,
        }),
    ))]
    pub(super) fn agrees(self) -> bool {
        let capped = match self.time { Some(time) => time == self.cap, None => self.cap == i64::MIN || self.of_birth };
        self.successor == self.epoch && self.cut_end < self.at && self.at - self.cut_end == 1 && capped
    }
}

/// Whether exactly one of the records that can commit a custody dependency carries it: a transaction, a restore or a stamped
/// restore.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == ((transaction && !restore && !stamped) || (!transaction && restore && !stamped)
        || (!transaction && !restore && stamped)),
))]
pub(super) fn one_carrier(transaction: bool, restore: bool, stamped: bool) -> bool {
    if transaction { !restore && !stamped } else { restore != stamped }
}
