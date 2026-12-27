//! When a level is compacted, which files one plan takes, and what a merge keeps.
//!
//! `verification/verus/w30_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How far the files of L0 hold back a writer.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum WriteStall {
    Normal,
    Slowdown,
    HardStop,
}

/// What the next file in key order does to the connected component that a sweep collects.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Sweep {
    /// It overlaps the component.
    Extend,
    /// It begins another one, and the seed was not in the last.
    Restart,
    /// It begins another one, and the last holds the seed.
    Stop,
}

#[cfg(verus_keep_ghost)]
verus! {
/// The target size of a level: L0 is one unit, and each level below holds ten times as much.
pub(super) open spec fn sized(base: int, level: u8) -> int {
    if level == 0 { base } else if level == 1 { 10 * base } else { 100 * base }
}

pub(super) open spec fn stall_rank(stall: WriteStall) -> int {
    match stall {
        WriteStall::Normal => 0,
        WriteStall::Slowdown => 1,
        WriteStall::HardStop => 2,
    }
}
}

/// The thresholds of L0 come in order: a merge of at least two files, then the slowdown, then the stop.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> target > 0 && 2 <= trigger && trigger <= slowdown && slowdown < stop,
))]
pub(super) fn thresholds_agree(target: u64, trigger: usize, slowdown: usize, stop: usize) -> bool {
    target > 0 && trigger >= 2 && trigger <= slowdown && slowdown < stop
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == sized(base as int, level)))]
pub(super) fn target_of(base: u64, level: u8) -> u128 {
    let base = base as u128;
    if level == 0 {
        base
    } else if level == 1 {
        10 * base
    } else {
        100 * base
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is HardStop <==> count >= stop,
        out is Slowdown <==> count < stop && count >= slowdown,
        out is Normal <==> count < stop && count < slowdown,
))]
pub(super) fn stall_of(count: usize, slowdown: usize, stop: usize) -> WriteStall {
    if count >= stop {
        WriteStall::HardStop
    } else if count >= slowdown {
        WriteStall::Slowdown
    } else {
        WriteStall::Normal
    }
}

/// The bytes of some files with one more. No set of files reaches the bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        total + size <= u128::MAX ==> out == total + size,
        total + size > u128::MAX ==> out == u128::MAX,
))]
pub(super) fn with_file(total: u128, size: u64) -> u128 {
    let size = size as u128;
    if total <= u128::MAX - size { total + size } else { u128::MAX }
}

/// Whether a level has reached its target size.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> target <= bytes))]
pub(super) fn is_full(bytes: u128, target: u128) -> bool {
    bytes >= target
}

/// Whether L0 is left as it is: it has neither the files nor the bytes that call for a merge.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> count < trigger && bytes < target))]
pub(super) fn may_wait(count: usize, trigger: usize, bytes: u128, target: u128) -> bool {
    count < trigger && bytes < target
}

/// Whether the smallest and the largest of some runs are of one tier.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> large <= 2 * small))]
pub(super) fn is_one_tier(small: u64, large: u64) -> bool {
    small > u64::MAX / 2 || large <= 2 * small
}

/// What a sweep does with the next file. A `gap` lies between it and the files collected so far.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Extend <==> !gap,
        out is Restart <==> gap && !selected,
        out is Stop <==> gap && selected,
))]
pub(super) fn sweep(gap: bool, selected: bool) -> Sweep {
    if !gap {
        Sweep::Extend
    } else if selected {
        Sweep::Stop
    } else {
        Sweep::Restart
    }
}

/// Whether two neighbouring versions of a key come newest first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> older < newer))]
pub(super) fn descends(newer: u64, older: u64) -> bool {
    newer > older
}

/// Whether a plan takes the versions of a key: the key is inside its bounds, an input `held` it, and they are in order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !below && !above && held && ordered))]
pub(super) fn admits_key(below: bool, above: bool, held: bool, ordered: bool) -> bool {
    !(below || above) && held && ordered
}

/// Whether the oldest snapshot sees a version.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> sequence <= snapshot))]
pub(super) fn is_visible(sequence: u64, snapshot: u64) -> bool {
    sequence <= snapshot
}

/// Whether a deletion goes away. Below the `bottom` lies nothing that it hides, and no file outside the plan is `shadowed` by it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> deleted && bottom && !shadowed))]
pub(super) fn drops_marker(deleted: bool, bottom: bool, shadowed: bool) -> bool {
    deleted && bottom && !shadowed
}

/// How many versions stay when the one at `index` is the newest that the oldest snapshot sees.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        dropped ==> out == index,
        !dropped && index < usize::MAX ==> out == index + 1,
        out >= index,
))]
pub(super) fn kept(index: usize, dropped: bool) -> usize {
    if dropped || index == usize::MAX { index } else { index + 1 }
}

/// Whether a merge may end in so many files. Only the bottom level may lose every key, and a merge inside L0 leaves one run.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out && outputs == 0 ==> bottom,
        out && top ==> outputs == 1,
        outputs == 1 ==> out,
        outputs > 1 ==> out == !top,
        outputs == 0 ==> out == (bottom && !top),
))]
pub(super) fn may_end_in(outputs: usize, bottom: bool, top: bool) -> bool {
    if outputs == 0 { bottom && !top } else { !top || outputs == 1 }
}

/// Whether an output is of the level of the plan and inside its bounds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> level && !below && !above))]
pub(super) fn admits_output(level: bool, below: bool, above: bool) -> bool {
    level && !(below || above)
}
