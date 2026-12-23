//! Whether the history of a row shows a change with all that it replaced, so that the change can be told as a transition.
//!
//! The change and the entry next to it must be told apart in order, each for all of valid time and with its content. Anything
//! else, such as another event of the same commit, an erased entry or an unknown version, can hide what the row held.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What one history entry leaves of the row.
#[derive(Clone, Copy)]
pub(crate) enum Leaves {
    Image,
    Nothing,
    /// The entry is erased, or does not name the write that it comes from.
    Unknown,
}

#[derive(Clone, Copy)]
pub(crate) struct Entry {
    pub(crate) at: Option<u64>,
    /// The entry holds for all of valid time.
    pub(crate) whole: bool,
    pub(crate) leaves: Leaves,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The entry before a change is a whole one of an earlier commit, and the reader reads its image if it left one.
pub(crate) open spec fn is_clear_before(at: u64, prior: Option<Entry>, readable: usize) -> bool {
    match prior {
        None => readable == 0,
        Some(prior) => prior.whole && (match prior.at { Some(older) => older < at, None => false }) && match prior.leaves {
            Leaves::Image => readable == 1,
            Leaves::Nothing => readable == 0,
            Leaves::Unknown => false,
        },
    }
}

/// No other event of the commit stands after the change.
pub(crate) open spec fn is_clear_after(at: u64, newer: Option<Option<u64>>) -> bool {
    match newer { None => true, Some(Some(newer)) => at < newer, Some(None) => false }
}

}

/// `newer` is the version of the entry after the change, where there is one, and `readable` counts the images before the
/// change that the reader reads.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (change.at == Some(at) && change.whole && !(change.leaves is Unknown)
        && is_clear_after(at, newer) && is_clear_before(at, prior, readable)),
))]
pub(super) fn is_clear(at: u64, newer: Option<Option<u64>>, change: Entry, prior: Option<Entry>, readable: usize) -> bool {
    let own = match change.at { Some(own) => own == at, None => false };
    let told = match change.leaves { Leaves::Unknown => false, Leaves::Image | Leaves::Nothing => true };
    let last = match newer { None => true, Some(Some(newer)) => at < newer, Some(None) => false };
    if !(own && change.whole && told && last) {
        return false;
    }
    let Some(prior) = prior else { return readable == 0; };
    let older = match prior.at { Some(older) => older < at, None => false };
    let read = match prior.leaves { Leaves::Image => readable == 1, Leaves::Nothing => readable == 0, Leaves::Unknown => false };
    prior.whole && older && read
}
