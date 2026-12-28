//! When the stream of a hub still counts, and what its followers know.
//!
//! `verification/verus/w39_c10_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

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
