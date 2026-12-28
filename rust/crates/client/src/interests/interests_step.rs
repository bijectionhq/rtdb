//! When the stream of a hub still counts, and what its followers know.
//!
//! `verification/verus/w39_c10_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn current(open: Option<u64>, run: u64) -> bool {
    open == Some(run)
}

pub(super) open spec fn recovered(stood: Option<u128>, standing: u128) -> bool {
    stood is Some && stood->Some_0 >= standing
}

}

/// Whether the stream that is open belongs to this run. A stream of an earlier run tells of a cursor that is gone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> current(open, run)))]
pub(super) fn is_current(open: Option<u64>, run: u64) -> bool {
    match open {
        Some(held) => held == run,
        None => false,
    }
}

/// Whether the end of a stream that stood this long is a new outage, with all of its sends. One that never stood is not.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> recovered(stood, standing)))]
pub(super) fn is_new_outage(stood: Option<u128>, standing: u128) -> bool {
    match stood {
        Some(nanos) => nanos >= standing,
        None => false,
    }
}

/// The version that a follower knows every change up to. Without a seat it knows of none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    covered matches Some(version) ==> out == version,
    covered is None ==> out == 0,
))]
pub(super) fn known_through(covered: Option<u64>) -> u64 {
    match covered {
        Some(version) => version,
        None => 0,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> count > 0 && !partial,
))]
pub(super) fn selections_admitted(count: usize, partial: bool) -> bool {
    count != 0 && !partial
}

/// Keep the first cut on a tie, including its timestamp.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if next.0 < held.0 { next } else { held },
    out.0 <= held.0 && out.0 <= next.0,
))]
pub(super) fn earlier_page<T>(held: (u64, T), next: (u64, T)) -> (u64, T) {
    if held.0 <= next.0 { held } else { next }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> at <= through))]
pub(super) fn complete_commit(at: u64, through: u64) -> bool {
    at <= through
}

pub(super) enum Image {
    Unnamed,
    Schema,
    Touched,
    Row,
    Range,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (image is Unnamed || image is Schema || image is Touched),
))]
pub(super) fn rebuild_rows(image: Image) -> bool {
    match image {
        Image::Unnamed | Image::Schema | Image::Touched => true,
        Image::Row | Image::Range => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> local && same_cut && answers == 1,
))]
pub(super) fn snapshot_page(local: bool, same_cut: bool, answers: usize) -> bool {
    local && same_cut && answers == 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> same_table && !observed,
))]
pub(super) fn snapshot_answer(same_table: bool, observed: bool) -> bool {
    same_table && !observed
}

/// A repeated cursor cannot advance either a row query or a section.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if repeated { None } else { Some(next) },
))]
pub(super) fn snapshot_resume<T>(next: T, repeated: bool) -> Option<T> {
    if repeated { None } else { Some(next) }
}

/// A zero span is neither a valid period nor any remaining lifetime.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> nanos > 0))]
pub(super) fn live_interval(nanos: u128) -> bool {
    nanos != 0
}

/// Wake at expiry unless the next check for suspension comes first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if end_vs_watch == Ordering::Greater { watch } else { end },
))]
pub(super) fn next_view_check<T>(end: T, watch: T, end_vs_watch: Ordering) -> T {
    match end_vs_watch {
        Ordering::Less | Ordering::Equal => end,
        Ordering::Greater => watch,
    }
}

pub(super) enum ViewCut {
    Head,
    Exact(u64),
    AtLeast(u64),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> local && match requested {
        ViewCut::Head => true,
        ViewCut::Exact(at) => version == at,
        ViewCut::AtLeast(at) => version >= at,
    },
))]
pub(super) fn admits_view(local: bool, requested: ViewCut, version: u64) -> bool {
    if !local { return false; }
    match requested {
        ViewCut::Head => true,
        ViewCut::Exact(at) => version == at,
        ViewCut::AtLeast(at) => version >= at,
    }
}

pub(super) enum SampleAge {
    Initial { elapsed: u128, period: u128 },
    Scheduled { remaining: u128 },
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> match age {
        SampleAge::Initial { elapsed, period } => elapsed < period,
        SampleAge::Scheduled { remaining } => remaining == 0,
    },
))]
pub(super) fn reuse_sample(age: SampleAge) -> bool {
    match age {
        SampleAge::Initial { elapsed, period } => elapsed < period,
        SampleAge::Scheduled { remaining } => !live_interval(remaining),
    }
}

pub(super) enum HeadReply {
    Malformed,
    Regressed,
    Accept,
}

pub(super) struct PriorHead {
    pub(super) version: u64,
    pub(super) same_basis: bool,
    pub(super) same_time: bool,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Malformed <==> (!local || answers != 0),
    out is Regressed <==> (local && answers == 0 && prior is Some
        && (version < prior->Some_0.version || (prior->Some_0.same_basis && !prior->Some_0.same_time))),
    out is Accept <==> (local && answers == 0 && match prior {
        None => true,
        Some(old) => old.version <= version && (!old.same_basis || old.same_time),
    }),
))]
pub(super) fn head_reply(local: bool, answers: usize, version: u64, prior: Option<PriorHead>) -> HeadReply {
    if !local || answers != 0 { return HeadReply::Malformed; }
    if let Some(old) = prior {
        if version < old.version || (old.same_basis && !old.same_time) {
            return HeadReply::Regressed;
        }
    }
    HeadReply::Accept
}

pub(super) enum Refresh {
    Deadline,
    Touched(u64),
    Restored(u64),
    Expired(Option<u64>),
}

/// A restore can move the lower bound back. Only expiry without a rebuild floor asks for an unconstrained head.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match reason {
        Refresh::Deadline => Some(previous),
        Refresh::Touched(at) => Some(at),
        Refresh::Restored(at) => Some(at),
        Refresh::Expired(floor) => floor,
    },
))]
pub(super) fn refresh_floor(previous: u64, reason: Refresh) -> Option<u64> {
    match reason {
        Refresh::Deadline => Some(previous),
        Refresh::Touched(at) | Refresh::Restored(at) => Some(at),
        Refresh::Expired(floor) => floor,
    }
}
