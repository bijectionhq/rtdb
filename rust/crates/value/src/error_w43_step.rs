//! Stable wire name of each overload dimension.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::Overload;

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn dimension_name(dimension: Overload) -> &'static str {
    match dimension {
        Overload::AwakeState => "rtdb/overloaded-awake-state",
        Overload::ChangeFeedBytes => "rtdb/overloaded-change-feed-bytes",
        Overload::CompactionBacklog => "rtdb/overloaded-compaction-backlog",
        Overload::Connections => "rtdb/overloaded-connections",
        Overload::Erase => "rtdb/overloaded-erase",
        Overload::Forks => "rtdb/overloaded-forks",
        Overload::IoLane => "rtdb/overloaded-io-lane",
        Overload::Pins => "rtdb/overloaded-pins",
        Overload::ShareBytes => "rtdb/overloaded-share-bytes",
        Overload::ShareStreams => "rtdb/overloaded-share-streams",
        Overload::UnpublishedBytes => "rtdb/overloaded-unpublished-bytes",
        Overload::WakesInFlight => "rtdb/overloaded-wakes-in-flight",
        Overload::WatchSessionBytes => "rtdb/overloaded-watch-session-bytes",
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == dimension_name(dimension)@))]
pub(super) const fn overload_code(dimension: Overload) -> &'static str {
    match dimension {
        Overload::AwakeState => "rtdb/overloaded-awake-state",
        Overload::WakesInFlight => "rtdb/overloaded-wakes-in-flight",
        Overload::Forks => "rtdb/overloaded-forks",
        Overload::Connections => "rtdb/overloaded-connections",
        Overload::ShareStreams => "rtdb/overloaded-share-streams",
        Overload::ShareBytes => "rtdb/overloaded-share-bytes",
        Overload::UnpublishedBytes => "rtdb/overloaded-unpublished-bytes",
        Overload::CompactionBacklog => "rtdb/overloaded-compaction-backlog",
        Overload::IoLane => "rtdb/overloaded-io-lane",
        Overload::Erase => "rtdb/overloaded-erase",
        Overload::Pins => "rtdb/overloaded-pins",
        Overload::WatchSessionBytes => "rtdb/overloaded-watch-session-bytes",
        Overload::ChangeFeedBytes => "rtdb/overloaded-change-feed-bytes",
    }
}
