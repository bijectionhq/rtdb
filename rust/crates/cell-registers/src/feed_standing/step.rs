//! Classification of a decoded standing for a non-ended head.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Input category for `decode_feed_standing`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum StandingFeedInput {
    Ended,
    Quarantined,
    Serving,
    SuspendingOrSuspended,
    Resuming,
}

/// Output category for `decode_feed_standing`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum FeedStandingTag {
    Quarantined,
    Serving,
    Suspended,
    Resuming,
}

/// Maps a decoded `Standing` category to `FeedStandingTag`, rejecting `Ended` on a non-End head.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (input is Ended) ==> (out is None),
        (input is Quarantined) ==> (out matches Some(FeedStandingTag::Quarantined)),
        (input is Serving) ==> (out matches Some(FeedStandingTag::Serving)),
        (input is SuspendingOrSuspended) ==> (out matches Some(FeedStandingTag::Suspended)),
        (input is Resuming) ==> (out matches Some(FeedStandingTag::Resuming)),
))]
pub fn feed_standing_kind(input: StandingFeedInput) -> Option<FeedStandingTag> {
    match input {
        StandingFeedInput::Ended => None,
        StandingFeedInput::Quarantined => Some(FeedStandingTag::Quarantined),
        StandingFeedInput::Serving => Some(FeedStandingTag::Serving),
        StandingFeedInput::SuspendingOrSuspended => Some(FeedStandingTag::Suspended),
        StandingFeedInput::Resuming => Some(FeedStandingTag::Resuming),
    }
}

/// Whether an ended standing is about the head that was read: both end at one position.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> end == through,
))]
pub fn ends_at(end: u64, through: u64) -> bool { end == through }

/// Whether the log answers for the commit that a hint names. A lost log may end below it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (lost || match hint { Some(at) => at <= through, None => true }),
))]
pub fn reaches_hint(lost: bool, hint: Option<u64>, through: u64) -> bool {
    match hint {
        Some(at) => lost || at <= through,
        None => true,
    }
}
