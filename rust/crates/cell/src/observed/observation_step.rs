//! How a standing and a local log determine the head visible in this pool.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::lifecycle::succession::Stage;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Location<T> {
    Local(T),
    Returning,
    Elsewhere,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Returning <==> home == Some(true) && (state is None),
    out is Elsewhere <==> home == Some(false) || (home == None && (state is None)),
    match state { Some(local) => home != Some(false) ==> out == Location::Local(local), None => !(out is Local) },
))]
pub(super) fn locate_log<T>(home: Option<bool>, state: Option<T>) -> Location<T> {
    match (home, state) {
        (Some(false), _) | (None, None) => Location::Elsewhere,
        (Some(true), None) => Location::Returning,
        (Some(true), Some(local)) | (None, Some(local)) => Location::Local(local),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match cut { Some(at) => at, None => u64::MAX },
))]
pub(super) fn standing_bound(cut: Option<u64>) -> u64 {
    match cut { Some(at) => at, None => u64::MAX }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (match frame { Some(at) => cut < at, None => false }),
))]
pub(super) fn ends_suspension(frame: Option<u64>, cut: u64) -> bool {
    match frame { Some(at) => at > cut, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> ended || !absent,
))]
pub(super) fn left_pool(ended: bool, absent: bool) -> bool {
    absent && !ended
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if ended { Stage::End } else if parked { Stage::Cold } else { Stage::Hot },
))]
// lean-link: seat_ownership = RTDB.System.Multi.Succession.headStage
pub(super) fn head_stage(ended: bool, parked: bool) -> Stage {
    if ended { Stage::End } else if parked { Stage::Cold } else { Stage::Hot }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum LogPosition {
    Writing,
    Parked(u64),
    Over(u64),
    Returning,
    Absent,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Position {
    Known(u64),
    AskTip,
    Missing,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match end {
        Some(at) => Position::Known(at),
        None => match log {
            LogPosition::Writing => Position::AskTip,
            LogPosition::Parked(at) | LogPosition::Over(at) => Position::Known(at),
            LogPosition::Returning | LogPosition::Absent => Position::Missing,
        },
    },
))]
pub(super) fn position_source(end: Option<u64>, log: LogPosition) -> Position {
    if let Some(at) = end { return Position::Known(at); }
    match log {
        LogPosition::Parked(at) | LogPosition::Over(at) => Position::Known(at),
        LogPosition::Writing => Position::AskTip,
        LogPosition::Returning | LogPosition::Absent => Position::Missing,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    writing ==> out == seated, !writing ==> out is None,
))]
pub(super) fn visible_writer<W>(writing: bool, seated: Option<W>) -> Option<W> {
    if writing { seated } else { None }
}
