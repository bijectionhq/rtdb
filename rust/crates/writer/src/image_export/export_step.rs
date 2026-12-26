//! Replay bounds and evidence accumulated for an exported cut.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> requested <= committed))]
pub(super) fn is_committed(committed: u64, requested: u64) -> bool {
    requested <= committed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> cut <= root))]
fn is_in_root(root: u64, cut: u64) -> bool {
    cut <= root
}

/// Even a cut at the root needs its own record to witness the writer epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= cut,
        root < cut ==> out == root + 1,
        root >= cut ==> out == cut,
))]
pub(super) fn scan_from(root: u64, cut: u64) -> u64 {
    if is_in_root(root, cut) { cut } else { root + 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match recorded { Some(time) => time, None => prior },
))]
pub(super) fn time_after<T>(prior: T, recorded: Option<T>) -> T {
    match recorded { Some(time) => time, None => prior }
}

/// An empty suffix leaves the root's position and time together.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match last { Some(pair) => pair, None => base },
))]
pub(super) fn reaches<T>(base: (u64, T), last: Option<(u64, T)>) -> (u64, T) {
    match last { Some(pair) => pair, None => base }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if at_cut { Some(epoch) } else { prior },
))]
pub(super) fn tenure_of<T>(prior: Option<T>, at_cut: bool, epoch: T) -> Option<T> {
    if at_cut { Some(epoch) } else { prior }
}

/// Without a store only the absence of slots permits an empty deadline image.
pub(super) enum Deadlines<T> {
    Read(T),
    Empty,
    Unreadable,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Deadlines::Read(objects) ==> store == Some(objects),
        out is Read <==> store is Some,
        out is Empty <==> store is None && !slots,
        out is Unreadable <==> store is None && slots,
))]
pub(super) fn deadlines_from<T>(store: Option<T>, slots: bool) -> Deadlines<T> {
    match store {
        Some(objects) => Deadlines::Read(objects),
        None if slots => Deadlines::Unreadable,
        None => Deadlines::Empty,
    }
}
