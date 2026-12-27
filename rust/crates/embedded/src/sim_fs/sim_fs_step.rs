//! What a crash, a barrier and an interrupted rename leave of a simulated disk.
//!
//! `verification/verus/w37_c02_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The bytes past the durable ones that a torn append of `len - synced` bytes keeps. It never keeps all of them.
pub(super) open spec fn torn(most: int, len: int, synced: int) -> int {
    if len <= synced { 0 } else if most < len - synced { most } else { len - synced - 1 }
}

/// The renames that still succeed after one more, and whether that one was interrupted.
pub(super) open spec fn counted(left: Option<usize>) -> (Option<usize>, bool) {
    match left {
        None => (None, false),
        Some(left) => if left == 0 { (None, true) } else { (Some((left - 1) as usize), false) },
    }
}

/// Whether a sync makes the bytes of a file durable: none of them was given up.
pub(super) open spec fn durable(lost: usize, synced: usize) -> bool {
    lost <= synced
}

}

/// Whether an edit from `start` on needs an image of the durable bytes first. One image serves until the next barrier.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (start < synced && !kept)))]
pub(super) fn needs_backup(start: usize, synced: usize, kept: bool) -> bool {
    start < synced && !kept
}

/// The pending bytes that a crash keeps of a file with `len` bytes. Only an append to the log tears: a file that goes back to
/// its image keeps none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if wal && !imaged { torn(most as int, len as int, synced as int) } else { 0 },
))]
pub(super) fn torn_tail(imaged: bool, wal: bool, most: usize, len: usize, synced: usize) -> usize {
    if imaged || !wal || len <= synced {
        0
    } else if most < len - synced {
        most
    } else {
        len - synced - 1
    }
}

/// Whether a file still holds bytes that no barrier made durable.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> len > synced))]
pub(super) fn overhangs(len: usize, synced: usize) -> bool {
    len > synced
}

/// Whether a durable name stands for another file by now, so that a crash undoes a rename.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (live is Some && live != Some(stable))))]
pub(super) fn renamed_over(stable: u64, live: Option<u64>) -> bool {
    match live {
        Some(live) => live != stable,
        None => false,
    }
}

/// Counts one rename against the armed interrupt.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == counted(left)))]
pub(super) fn count_rename(left: Option<usize>) -> (Option<usize>, bool) {
    match left {
        None => (None, false),
        Some(left) => if left == 0 { (None, true) } else { (Some(left - 1), false) },
    }
}

/// Whether a sync makes the bytes of a file durable. After a failed one, no later sync writes the bytes that it gave up.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> durable(lost, synced)))]
pub(super) fn makes_durable(lost: usize, synced: usize) -> bool {
    lost <= synced
}

/// Whether a handle still names a file of the running disk. A crash starts a new generation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (opened == running && present)))]
pub(super) fn is_current(opened: u64, running: u64, present: bool) -> bool {
    opened == running && present
}

/// The position after a write of `len` bytes at `offset`, or `None` past every length.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> offset + len <= usize::MAX,
    out matches Some(end) ==> end == offset + len,
))]
pub(super) fn write_end(offset: usize, len: usize) -> Option<usize> {
    if len <= usize::MAX - offset { Some(offset + len) } else { None }
}

/// The length of a file after a write that ends at `end`. A write never shortens a file.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out >= len,
    out >= end,
    out == len || out == end,
))]
pub(super) fn grown(len: usize, end: usize) -> usize {
    if end > len { end } else { len }
}
