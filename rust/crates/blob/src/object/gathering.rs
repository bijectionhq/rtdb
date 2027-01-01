//! When a listing is complete, and whether it began after a probe.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the pages taken so far amount to.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug)]
pub(super) enum Progress {
    /// Every page so far was read, and the last of them names another.
    Open,
    /// Every page was read, and the last of them names no other.
    Ended,
    /// A page was refused, or one was offered after the end. No later page repairs it.
    Broken,
}

/// The provider's answer for one page.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug)]
pub(super) enum Page { Refused, More, Last }

/// The answer for one page, where `more` says whether it names another and is `None` for a refused one.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Refused <==> more is None,
    out is More <==> more == Some(true),
    out is Last <==> more == Some(false),
))]
pub(super) fn page_seen(more: Option<bool>) -> Page {
    match more {
        None => Page::Refused,
        Some(true) => Page::More,
        Some(false) => Page::Last,
    }
}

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

/// The later of two observations.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    one <= out, other <= out, out == one || out == other,
))]
pub(super) fn later(one: u64, other: u64) -> u64 {
    if one <= other { other } else { one }
}

/// Whether a reading that began at `read` began after a probe that had answered at `seen`. Equal places come from no
/// two draws, so they are refused.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (read > seen)))]
pub(super) fn began_after(read: u64, seen: u64) -> bool { read > seen }

/// A place drawn once an observation had answered.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Observed(pub(super) u64);

/// A place drawn before the first request of a reading. Only a reading makes one.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadSince(pub(super) u64);

#[cfg(verus_keep_ghost)]
verus! {
    impl Observed {
        pub closed spec fn place(self) -> u64 { self.0 }
    }

    impl ReadSince {
        pub closed spec fn place(self) -> u64 { self.0 }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Observed {
    /// What follows this follows both.
    #[must_use]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        self.place() <= out.place(), other.place() <= out.place(), out == self || out == other,
    ))]
    pub fn latest(self, other: Self) -> Self { Self(later(self.0, other.0)) }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ReadSince {
    /// The place from which this reading and `other` both hold.
    #[must_use]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.place() <= self.place(), out.place() <= other.place(), out == self || out == other,
    ))]
    pub fn earliest(self, other: Self) -> Self { Self(earlier(self.0, other.0)) }

    /// Whether the whole reading began after the observation had answered.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.place() > observed.place())))]
    pub fn follows(self, observed: Observed) -> bool { began_after(self.0, observed.0) }
}
