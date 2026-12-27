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
