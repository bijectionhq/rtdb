//! What a simulated machine has published, who may create or open it, and which of its calls fail.
//!
//! `verification/verus/embedded_simulation` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The marker of a site, which names its storage kind.
#[derive(Clone, Copy)]
pub(super) enum Publication<P> {
    Empty,
    Creating(P),
    /// The barrier of the publication failed. A crash may still take the marker back.
    Uncertain(P),
    Ready(P),
}

/// What a creation finds.
pub(super) enum Creation {
    Fresh,
    /// A creation of the same kind was cut short here.
    Restarts,
    Occupied,
}

/// What an opening finds.
pub(super) enum Opening {
    Serves,
    /// The marker has to be made durable first.
    Settles,
    Absent,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn owner<P>(held: Publication<P>) -> Option<P> {
    match held {
        Publication::Empty => None,
        Publication::Creating(kind) => Some(kind),
        Publication::Uncertain(kind) => Some(kind),
        Publication::Ready(kind) => Some(kind),
    }
}

pub(super) open spec fn after_crash<P>(held: Publication<P>) -> Publication<P> {
    match held {
        Publication::Uncertain(kind) => Publication::Creating(kind),
        _ => held,
    }
}

/// Where a publication stands. `uncertain` is `None` where its barrier held.
pub(super) open spec fn after_barrier<P>(kind: P, uncertain: Option<bool>) -> Publication<P> {
    match uncertain {
        None => Publication::Ready(kind),
        Some(true) => Publication::Uncertain(kind),
        Some(false) => Publication::Creating(kind),
    }
}

}

/// The storage kind that has the site.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == owner(held)))]
pub(super) fn holder<P: Copy>(held: Publication<P>) -> Option<P> {
    match held {
        Publication::Empty => None,
        Publication::Creating(kind) => Some(kind),
        Publication::Uncertain(kind) => Some(kind),
        Publication::Ready(kind) => Some(kind),
    }
}

/// Whether a caller sees a database there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (*held is Ready || *held is Uncertain)))]
pub(super) fn is_present<P>(held: &Publication<P>) -> bool {
    match held {
        Publication::Ready(_) | Publication::Uncertain(_) => true,
        Publication::Empty | Publication::Creating(_) => false,
    }
}

/// `own` says that the marker is of the kind that asks, and `vacant` that no image lies there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Fresh <==> (*held is Empty && vacant),
    out is Restarts <==> (*held is Creating && own),
))]
pub(super) fn creation<P>(held: &Publication<P>, own: bool, vacant: bool) -> Creation {
    match held {
        Publication::Empty => if vacant { Creation::Fresh } else { Creation::Occupied },
        Publication::Creating(_) => if own { Creation::Restarts } else { Creation::Occupied },
        Publication::Uncertain(_) | Publication::Ready(_) => Creation::Occupied,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Serves <==> (*held is Ready && own),
    out is Settles <==> (*held is Uncertain && own),
))]
pub(super) fn opening<P>(held: &Publication<P>, own: bool) -> Opening {
    if !own { return Opening::Absent; }
    match held {
        Publication::Ready(_) => Opening::Serves,
        Publication::Uncertain(_) => Opening::Settles,
        Publication::Empty | Publication::Creating(_) => Opening::Absent,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == after_crash(held)))]
pub(super) fn crashed<P: Copy>(held: Publication<P>) -> Publication<P> {
    match held {
        Publication::Uncertain(kind) => Publication::Creating(kind),
        Publication::Empty => Publication::Empty,
        Publication::Creating(kind) => Publication::Creating(kind),
        Publication::Ready(kind) => Publication::Ready(kind),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == after_barrier(kind, uncertain)))]
pub(super) fn concluded<P>(kind: P, uncertain: Option<bool>) -> Publication<P> {
    match uncertain {
        None => Publication::Ready(kind),
        Some(true) => Publication::Uncertain(kind),
        Some(false) => Publication::Creating(kind),
    }
}

/// Whether a draw is one of the `rate` in a thousand that fail.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> draw % 1_000 < rate))]
pub(super) fn strikes(draw: u32, rate: u32) -> bool {
    draw % 1_000 < rate
}

/// A write ending exactly at the disk limit fits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (match capacity {
        None => false,
        Some(limit) => offset as int + length as int > limit as int,
    }),
))]
pub(super) fn exceeds_capacity(capacity: Option<u64>, offset: u64, length: u64) -> bool {
    match capacity {
        None => false,
        Some(limit) => offset > limit || length > limit - offset,
    }
}
