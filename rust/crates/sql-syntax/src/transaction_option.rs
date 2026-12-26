//! The option names shared by transaction syntax and binding.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum TransactionOptionName {
    SnapshotTime,
    SnapshotToken,
    ClockTime,
    AwaitToken,
    TimeZone,
    SystemTime,
    Metadata,
    Async,
}

use self::TransactionOptionName as Name;

/// Return the key and the number of keywords to consume.
/// Only TIME ZONE spans two tokens.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if word@ == "TIME"@ && zone_follows { Some((Name::TimeZone, 2usize)) }
        else if word@ == "TIMEZONE"@ { Some((Name::TimeZone, 1usize)) }
        else if word@ == "SNAPSHOT_TIME"@ { Some((Name::SnapshotTime, 1usize)) }
        else if word@ == "SNAPSHOT_TOKEN"@ { Some((Name::SnapshotToken, 1usize)) }
        else if word@ == "CLOCK_TIME"@ { Some((Name::ClockTime, 1usize)) }
        else if word@ == "AWAIT_TOKEN"@ { Some((Name::AwaitToken, 1usize)) }
        else if word@ == "SYSTEM_TIME"@ { Some((Name::SystemTime, 1usize)) }
        else if word@ == "METADATA"@ { Some((Name::Metadata, 1usize)) }
        else if word@ == "ASYNC"@ { Some((Name::Async, 1usize)) }
        else { None },
    out matches Some(pair) ==> (pair.1 == 1 || (pair.0 is TimeZone && pair.1 == 2)),
    out == Some((Name::TimeZone, 2usize)) <==> (word@ == "TIME"@ && zone_follows),
))]
pub(crate) fn option_name(word: &str, zone_follows: bool) -> Option<(Name, usize)> {
    if word == "TIME" && zone_follows { return Some((Name::TimeZone, 2)); }
    let name = if word == "TIMEZONE" { Name::TimeZone }
        else if word == "SNAPSHOT_TIME" { Name::SnapshotTime }
        else if word == "SNAPSHOT_TOKEN" { Name::SnapshotToken }
        else if word == "CLOCK_TIME" { Name::ClockTime }
        else if word == "AWAIT_TOKEN" { Name::AwaitToken }
        else if word == "SYSTEM_TIME" { Name::SystemTime }
        else if word == "METADATA" { Name::Metadata }
        else if word == "ASYNC" { Name::Async }
        else { return None };
    Some((name, 1))
}
