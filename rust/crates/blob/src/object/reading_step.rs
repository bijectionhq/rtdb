//! The two places of a reading, and what a value that follows from the reading keeps of them.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::gathering::{Observed, ReadSince};

/// Where a reading began and where it had ended. Only [`narrowed`] changes a place, and only to an earlier beginning.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Span {
    pub(super) since: ReadSince,
    pub(super) answered: Observed,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.since == since, out.answered == answered))]
pub(super) fn spanned(since: ReadSince, answered: Observed) -> Span {
    Span { since, answered }
}

/// The place that an observation has to precede for the reading to follow it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == span.since))]
pub(super) fn began(span: Span) -> ReadSince {
    span.since
}

/// The place that a later reading has to follow.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == span.answered))]
pub(super) fn ended(span: Span) -> Observed {
    span.answered
}

/// The span of a value that also rests on a reading from `other`: it follows no probe that either of the two does not.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.answered == span.answered,
    out.since.place() <= span.since.place(),
    out.since.place() <= other.place(),
    out.since == span.since || out.since == other,
))]
pub(super) fn narrowed(span: Span, other: ReadSince) -> Span {
    Span { since: span.since.earliest(other), answered: span.answered }
}
