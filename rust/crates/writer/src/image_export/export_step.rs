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

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: export_checkpoint = RTDB.Writer.ExportCheckpoint.receiptStatus
pub(super) open spec fn receipt_status_spec<T, E>(lookup: Result<Option<T>, E>) -> Result<bool, E> {
    match lookup {
        Err(reason) => Err(reason),
        Ok(record) => match record {
            None => Ok(false),
            Some(_) => Ok(true),
        },
    }
}
}

/// Only a published receipt settles the erase. A failed read cannot answer either way.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == receipt_status_spec(lookup)))]
pub(super) fn receipt_status<T, E>(lookup: Result<Option<T>, E>) -> Result<bool, E> {
    match lookup {
        Ok(Some(_)) => Ok(true),
        Ok(None) => Ok(false),
        Err(error) => Err(error),
    }
}

/// Only a retained cut without a store or slots permits an empty deadline image.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: export_checkpoint
pub(super) enum Deadlines<T> {
    Read(T),
    Empty,
    Unreadable,
    Retired,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: export_checkpoint = RTDB.Writer.ExportCheckpoint.select
pub(super) open spec fn deadlines_from_spec<T>(
    store: Option<T>, slots: bool, version: u64, kept_from: u64,
) -> Deadlines<T> {
    if kept_from <= version {
        match store {
            Some(objects) => Deadlines::Read(objects),
            None => if slots { Deadlines::Unreadable } else { Deadlines::Empty },
        }
    } else { Deadlines::Retired }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == deadlines_from_spec(store, slots, version, kept_from),
        out matches Deadlines::Read(objects) ==> store == Some(objects),
        out is Retired <==> version < kept_from,
        out is Read <==> version >= kept_from && store is Some,
        out is Empty <==> version >= kept_from && store is None && !slots,
        out is Unreadable <==> version >= kept_from && store is None && slots,
))]
pub(super) fn deadlines_from<T>(store: Option<T>, slots: bool, version: u64, kept_from: u64) -> Deadlines<T> {
    if version < kept_from { return Deadlines::Retired; }
    match store {
        Some(objects) => Deadlines::Read(objects),
        None if slots => Deadlines::Unreadable,
        None => Deadlines::Empty,
    }
}
