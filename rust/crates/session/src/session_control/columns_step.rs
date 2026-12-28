//! By which columns a SHOW is described before it runs.
//!
//! `verification/verus/statement_choices` mounts this file, and `rust/crates/session` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The names whose SHOW has columns of its own, and all others.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ShownName {
    ClockTime,
    SnapshotToken,
    TimeZone,
    BoundedRetry,
    StandardStrings,
    LatestSubmitted,
    LatestCompleted,
    Setting,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Columns {
    /// One instant, never null.
    Instant,
    /// One text, never null.
    Text,
    /// One text that may be null.
    MaybeText,
    /// One boolean that may be null.
    MaybeFlag,
    /// The last transaction that the session sent.
    Submitted,
    /// The last transaction of each database.
    Completed,
}

/// Only a name that every session has a value for is described as never null. A setting may have none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Instant <==> name is ClockTime,
    out is Text <==> name is SnapshotToken || name is TimeZone || name is BoundedRetry,
    out is MaybeText <==> name is Setting,
    out is MaybeFlag <==> name is StandardStrings,
    out is Submitted <==> name is LatestSubmitted,
    out is Completed <==> name is LatestCompleted,
))]
pub(super) fn columns_of(name: ShownName) -> Columns {
    match name {
        ShownName::ClockTime => Columns::Instant,
        ShownName::SnapshotToken | ShownName::TimeZone | ShownName::BoundedRetry => Columns::Text,
        ShownName::StandardStrings => Columns::MaybeFlag,
        ShownName::LatestSubmitted => Columns::Submitted,
        ShownName::LatestCompleted => Columns::Completed,
        ShownName::Setting => Columns::MaybeText,
    }
}

#[cfg(test)]
#[test]
fn only_a_name_with_a_value_in_every_session_is_described_as_never_null() {
    for name in [ShownName::SnapshotToken, ShownName::TimeZone, ShownName::BoundedRetry] {
        assert_eq!(columns_of(name), Columns::Text);
    }
    assert_eq!(columns_of(ShownName::ClockTime), Columns::Instant);
    assert_eq!(columns_of(ShownName::Setting), Columns::MaybeText);
    assert_eq!(columns_of(ShownName::StandardStrings), Columns::MaybeFlag);
    assert_eq!(columns_of(ShownName::LatestSubmitted), Columns::Submitted);
    assert_eq!(columns_of(ShownName::LatestCompleted), Columns::Completed);
}
