//! The pins that readers hold at one version. `verification/verus/read_pin` mounts this file.
//!
//! The time never rises while a pin stays, because nobody knows which of them set it. A lower time only keeps more history.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How many pins hold a version, and the lowest time that one of them reads at.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Held {
    pub(super) pins: usize,
    pub(super) time: i64,
}

/// The pins once another one that reads at `time` holds the version.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.time <= time,
    held matches Some(held) ==> out.time <= held.time && (out.time == time || out.time == held.time),
    held is None ==> out.pins == 1 && out.time == time,
    held matches Some(held) ==> (held.pins < usize::MAX ==> out.pins == held.pins + 1),
    out.pins > 0,
))]
pub(super) fn join(held: Option<Held>, time: i64) -> Held {
    match held {
        None => Held { pins: 1, time },
        Some(held) => Held {
            pins: if held.pins < usize::MAX { held.pins + 1 } else { held.pins },
            time: if held.time < time { held.time } else { time },
        },
    }
}

/// The pins once one of them is gone, or nothing if it was the last.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> held.pins > 1,
    out matches Some(left) ==> left.pins == held.pins - 1 && left.time == held.time,
))]
pub(super) fn leave(held: Held) -> Option<Held> {
    if held.pins > 1 { Some(Held { pins: held.pins - 1, time: held.time }) } else { None }
}
