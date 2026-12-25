//! What a SHOW reads besides the settings of its session, and who may read it.
//!
//! `verification/verus/statement_choices` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The names that SHOW answers from the progress of the database, and all others.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Shown {
    AwaitToken,
    LatestSubmitted,
    LatestCompleted,
    SnapshotToken,
    Other,
}

/// What a statement asks of the progress of the database.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ProgressAsked {
    Nothing,
    /// It sets the version that later reads wait for.
    Sets,
    Shows(Shown),
}

/// What a SHOW reads of the progress of the database.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Progress {
    pub await_token: bool,
    pub snapshot_token: bool,
    pub last_error: bool,
    pub databases: bool,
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
