//! When a listing is complete, and whether it began after a probe.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the pages taken so far amount to.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
pub(super) enum Progress {
    /// Every page so far was read, and the last of them names another.
    Open,
    /// Every page was read, and the last of them names no other.
    Ended,
    /// A page was refused, or one was offered after the end. No later page repairs it.
    Broken,
}

/// The provider's answer for one page.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
pub(super) enum Page { Refused, More, Last }

/// The caller relies on `Ended` standing for all pages of one listing: a refusal never reads as an empty page.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ended <==> before is Open && page is Last,
    out is Open <==> before is Open && page is More,
))]
pub(super) fn after_page(before: Progress, page: Page) -> Progress {
    match before {
        Progress::Open => match page {
            Page::More => Progress::Open,
            Page::Last => Progress::Ended,
            Page::Refused => Progress::Broken,
        },
        Progress::Ended | Progress::Broken => Progress::Broken,
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (progress is Ended)))]
pub(super) fn is_whole(progress: Progress) -> bool {
    match progress {
        Progress::Ended => true,
        Progress::Open | Progress::Broken => false,
    }
}

/// The place in the process's order from which both of two readings hold.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= one, out <= other, out == one || out == other,
))]
pub(super) fn earlier(one: u64, other: u64) -> u64 {
    if one <= other { one } else { other }
}

/// Whether a reading that began at `read` began after a probe that had answered at `seen`. Equal places come from no
/// two draws, so they are refused.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (read > seen)))]
pub(super) fn began_after(read: u64, seen: u64) -> bool { read > seen }
