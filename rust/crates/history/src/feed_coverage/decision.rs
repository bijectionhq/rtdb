//! Decision rules for one pool feed reader.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Interruption {
    /// No answer, or a connection that closed after the last delivered page.
    Disconnected,
    /// The position may itself have been refused.
    Refused,
    /// Expiry, missing history or a page outside the requested run.
    Gap,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Recovery {
    Resume,
    Resample,
}

/// A subscriber can bound consecutive reconnects before forcing a fresh sample.
/// A gap must begin a new run, however generous the retry policy.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Resume <==> (reason is Disconnected && !exhausted),
    reason is Gap ==> out is Resample,
    reason is Refused ==> out is Resample,
))]
pub fn recovery(reason: Interruption, exhausted: bool) -> Recovery {
    match reason {
        Interruption::Disconnected => if exhausted { Recovery::Resample } else { Recovery::Resume },
        Interruption::Refused | Interruption::Gap => Recovery::Resample,
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Commit {
    Absent,
    Versioned,
    Unversioned,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> hint is Unversioned))]
pub(super) fn owes_read(hint: Commit) -> bool {
    matches!(hint, Commit::Unversioned)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !left && !owed,
    left ==> !out,
    owed ==> !out,
))]
pub(super) fn swept(left: bool, owed: bool) -> bool {
    !left && !owed
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Observation {
    Read,
    Departed,
    Retry,
    Quiet,
}

/// Silence cannot establish a departure. On opening even a held cursor owes a baseline read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Retry <==> serves is None,
    out is Read <==> (serves == Some(true) && (opening || !swept)),
    out is Departed <==> (serves == Some(false) && (opening || swept || owed)),
    opening ==> !(out is Quiet),
))]
pub(super) fn observe(serves: Option<bool>, opening: bool, swept: bool, owed: bool) -> Observation {
    match serves {
        None => Observation::Retry,
        Some(true) => if opening || !swept { Observation::Read } else { Observation::Quiet },
        Some(false) => if opening || swept || owed { Observation::Departed } else { Observation::Quiet },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> follows && selected,
    !follows ==> !out,
    !selected ==> !out,
))]
pub(super) fn accepted(follows: bool, selected: bool) -> bool {
    follows && selected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> echoed && held_valid && next_valid,
))]
pub(super) fn continues(echoed: bool, held_valid: bool, next_valid: bool) -> bool {
    echoed && held_valid && next_valid
}

/// A full share unless the remaining set is smaller.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= count,
    count <= least ==> out == count,
    turn <= count ==> out >= turn,
    out <= turn || out <= least,
))]
pub(super) fn share_size(count: usize, turn: usize, least: usize) -> usize {
    let wanted = if turn < least { least } else { turn };
    if wanted < count { wanted } else { count }
}
