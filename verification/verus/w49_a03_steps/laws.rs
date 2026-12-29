//! A lost log can fall short of a hint, but its standing must still name its exact end.

use crate::feed_standing_step::{StandingFeedInput, ends_at, feed_standing_kind, reaches_hint};
use vstd::prelude::*;

verus! {

pub fn terminal_sample(lost: bool, hint: Option<u64>, through: u64, end: u64) -> (accepted: bool)
    ensures
        accepted <==> (end == through && (lost || hint is None || (hint matches Some(at) && at <= end))),
{
    reaches_hint(lost, hint, through) && ends_at(end, through)
}

pub fn live_sample(input: StandingFeedInput, hint: Option<u64>, through: u64) -> (accepted: bool)
    ensures
        accepted <==> (!(input is Ended) && (hint is None || (hint matches Some(at) && at <= through))),
{
    reaches_hint(false, hint, through) && feed_standing_kind(input).is_some()
}

}
