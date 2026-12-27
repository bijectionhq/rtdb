//! Pure decisions of a page of pending deadlines: how far its scan goes, how many rows it keeps and what its token tells.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The most entries that one batch of a scan holds.
pub(crate) open spec fn batch() -> int { 64 }

/// Whether a batch of `scanned` entries was cut short by its size, so that more can follow it.
pub(crate) open spec fn is_full(scanned: usize) -> bool { scanned >= batch() }

/// The writer epoch that a token names, which is zero for a reader of a restricted scope.
pub(crate) open spec fn named_epoch(raw: bool, epoch: u64) -> u64 { if raw { epoch } else { 0 } }

/// The root that a token names. A restricted reader gets the one that says nothing.
pub(crate) open spec fn named_root<T>(raw: bool, own: Option<T>, hidden: T) -> Option<T> {
    if raw { own } else { Some(hidden) }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == batch(),
))]
pub(super) fn batch_size() -> usize {
    64
}

/// Whether a batch that holds `scanned` entries takes one more.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !is_full(scanned),
))]
pub(super) fn takes_more(scanned: usize) -> bool {
    scanned < 64
}

/// Whether a scan reads another batch: the page has no row past its `limit` yet, and the `last` batch did not end the index.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (found <= limit && is_full(last)),
))]
pub(super) fn scans_on(found: usize, limit: usize, last: usize) -> bool {
    found <= limit && last >= 64
}

/// The rows that a page keeps until it is told: its own, and the one that shows that another page follows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires limit < usize::MAX,
    ensures out == limit + 1,
))]
pub(super) fn with_next(limit: usize) -> usize {
    limit + 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == named_root(raw, own, hidden),
))]
pub(super) fn told_root<T>(raw: bool, own: Option<T>, hidden: T) -> Option<T> {
    if raw {
        own
    } else {
        Some(hidden)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == named_epoch(raw, epoch),
))]
pub(super) fn told_epoch(raw: bool, epoch: u64) -> u64 {
    if raw { epoch } else { 0 }
}

/// Whether a page says that its database has ended, which it does not tell a reader of a restricted scope.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (raw && terminal),
))]
pub(super) fn told_end(raw: bool, terminal: bool) -> bool {
    raw && terminal
}
