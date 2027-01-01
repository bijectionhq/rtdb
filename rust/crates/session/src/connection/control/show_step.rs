//! What a SHOW reads besides the settings of its session, and who may read it.
//!
//! `verification/verus/statement_choices` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The names that SHOW answers from the progress of the database, and all others.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Shown {
    AwaitToken,
    LatestSubmitted,
    LatestCompleted,
    SnapshotToken,
    Other,
}

/// What a statement asks of the progress of the database.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ProgressAsked {
    Nothing,
    /// It sets the version that later reads wait for.
    Sets,
    Shows(Shown),
}

/// What a SHOW reads of the progress of the database.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Progress {
    pub await_token: bool,
    pub snapshot_token: bool,
    pub last_error: bool,
    pub databases: bool,
}

/// A cell that the read behind the SHOW gives.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ReadCell {
    SnapshotToken,
    ClockTime,
    TimeZone,
}

/// A cell that the session gives.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SessionCell {
    ReadOnly,
    ApplicationName,
    AwaitToken,
    Setting,
}

/// A cell that is the same in every session.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum FixedCell {
    BoundedRetry,
    StandardStrings,
}

/// What a SHOW answers with.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ShowRow {
    /// The last transaction that the session sent.
    Submitted,
    /// The last transaction of each database.
    Completed,
    Read(ReadCell),
    Session(SessionCell),
    Fixed(FixedCell),
}

/// Whether only a reader who sees every row may show it: each of these moves with writes of rows that a label can hide.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !(shown is Other)))]
pub(super) fn tells_progress(shown: Shown) -> bool {
    match shown {
        Shown::AwaitToken | Shown::LatestSubmitted | Shown::LatestCompleted | Shown::SnapshotToken => true,
        Shown::Other => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (asked is Sets || (asked matches ProgressAsked::Shows(shown) && !(shown is Other))),
))]
pub(super) fn needs_progress_authority(asked: ProgressAsked) -> bool {
    match asked {
        ProgressAsked::Nothing => false,
        ProgressAsked::Sets => true,
        ProgressAsked::Shows(shown) => tells_progress(shown),
    }
}

/// `checked` is a SHOW that runs as a read of its transaction. Only such a read has a snapshot token. A quoted name is not
/// checked and names the setting of that name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.await_token <==> shown is AwaitToken || shown is LatestSubmitted,
    out.snapshot_token <==> checked && shown is SnapshotToken,
    out.last_error <==> shown is LatestSubmitted,
    out.databases <==> shown is LatestCompleted,
))]
pub(super) fn progress_shown(shown: Shown, checked: bool) -> Progress {
    let nothing = Progress { await_token: false, snapshot_token: false, last_error: false, databases: false };
    match shown {
        Shown::AwaitToken => Progress { await_token: true, ..nothing },
        Shown::LatestSubmitted => Progress { await_token: true, last_error: true, ..nothing },
        Shown::LatestCompleted => Progress { databases: true, ..nothing },
        Shown::SnapshotToken => Progress { snapshot_token: checked, ..nothing },
        Shown::Other => nothing,
    }
}

/// Only a checked SHOW has the snapshot token and the clock of a read. A quoted name that is not checked is the setting of that name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    checked ==> out == named,
    !checked && (named == ShowRow::Read(ReadCell::SnapshotToken) || named == ShowRow::Read(ReadCell::ClockTime))
        ==> out == ShowRow::Session(SessionCell::Setting),
    !(named == ShowRow::Read(ReadCell::SnapshotToken) || named == ShowRow::Read(ReadCell::ClockTime)) ==> out == named,
))]
pub(super) fn row_shown(named: ShowRow, checked: bool) -> ShowRow {
    match named {
        ShowRow::Read(ReadCell::SnapshotToken | ReadCell::ClockTime) => if checked { named } else { ShowRow::Session(SessionCell::Setting) },
        _ => named,
    }
}

/// The word for a switch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if switched { on } else { off }))]
pub(super) fn switch_word<T>(switched: bool, on: T, off: T) -> T {
    if switched { on } else { off }
}

#[cfg(test)]
#[test]
fn a_show_reads_progress_only_under_a_name_that_tells_it() {
    let nothing = Progress { await_token: false, snapshot_token: false, last_error: false, databases: false };
    for checked in [false, true] {
        assert_eq!(progress_shown(Shown::Other, checked), nothing);
        for shown in [Shown::AwaitToken, Shown::LatestSubmitted, Shown::LatestCompleted] {
            assert!(tells_progress(shown));
            assert_ne!(progress_shown(shown, checked), nothing);
        }
    }
    assert!(needs_progress_authority(ProgressAsked::Sets) && !needs_progress_authority(ProgressAsked::Nothing));
    assert!(tells_progress(Shown::SnapshotToken) && !tells_progress(Shown::Other));
    assert!(progress_shown(Shown::SnapshotToken, true).snapshot_token);
    assert_eq!(progress_shown(Shown::SnapshotToken, false), nothing);
}

#[cfg(test)]
#[test]
fn an_unchecked_read_name_shows_the_setting_of_that_name() {
    for cell in [ReadCell::SnapshotToken, ReadCell::ClockTime] {
        assert_eq!(row_shown(ShowRow::Read(cell), true), ShowRow::Read(cell));
        assert_eq!(row_shown(ShowRow::Read(cell), false), ShowRow::Session(SessionCell::Setting));
    }
    assert_eq!(row_shown(ShowRow::Read(ReadCell::TimeZone), false), ShowRow::Read(ReadCell::TimeZone));
    assert_eq!((switch_word(true, "on", "off"), switch_word(false, "on", "off")), ("on", "off"));
}
